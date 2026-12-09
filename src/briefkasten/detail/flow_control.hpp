// Copyright (c) 2021-2026 Tim Niklas Uhl
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files (the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
// the Software, and to permit persons to whom the Software is furnished to do so,
// subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
// FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
// COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
// IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
// CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

#pragma once

#include <mpi.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include <kassert/kassert.hpp>

#include "./definitions.hpp"

namespace briefkasten::internal {

/// @brief Credit-based flow control: a rank only sends a buffer if the receiving peer has made room for it.
///
/// Directions are always seen from this rank: in/inbound = peer -> this rank, out/outbound = this rank -> peer.
///
/// Per peer, all counts are totals in credits:
///   - sender:   may send a buffer costing c credits iff c <= out_allowed - out_sent.
///   - receiver: keeps in_granted - in_received <= window_credits and sends a grant carrying in_granted
///               whenever at least half a window has freed up.
///
/// One credit is an element (CreditUnit::elements, the default) or a buffer (CreditUnit::buffers). In elements, a
/// buffer of n elements costs n credits, and the window of W buffers is W * B credits, B the buffer capacity. That bounds the payload
/// in flight per peer, but not the number of messages: partially filled buffers (idle flush, termination drain) make
/// more than W of them. In buffers, a buffer of n elements costs max(1, ceil(n / B)) credits, and the window is W. Since no
/// buffer costs less than its share of B, this bounds both: at most W messages and W * B elements in flight per peer,
/// so a receiver never holds more than (peers * W) unexpected messages (MPI matching, e.g. PSM2's receive
/// descriptors). Everything that bounds a proxy's memory stays in elements: an outstanding credit stands for at most
/// elements_per_credit elements (1 or B).
///
/// Grants carry totals, so a stale or reordered grant is harmless (the sender takes the max), and a grant
/// due while another is in flight is merged into the next one. The initial window is implicit: every rank
/// derives the same value from the config, so start-up needs no messages. Grants use their own tag and are
/// not counted by termination detection.
///
/// Redirection: buffers from a proxied peer (one this rank is the proxy for) may contain messages this rank has to
/// forward. To such peers it only grants if num_redirect_elements_buffered_ + sum_proxied_in_credit_ plus the grant
/// stays within max_num_redirect_elements, i.e. it never allows more than it can forward. This is what keeps the
/// receive handler from blocking. sum_proxied_in_credit_ is in elements for both credit units: outstanding credits times
/// elements_per_credit, an upper bound on what the proxied peers may still send.
class FlowController {
public:
    struct Peer {
        bool proxied = false;  ///< this rank is the peer's proxy: its buffers may contain messages to forward
        // outbound: this rank -> peer
        std::size_t out_sent = 0;
        std::size_t out_allowed = 0;  ///< from the peer's latest grant
        // inbound: peer -> this rank
        std::size_t in_received = 0;
        std::size_t in_granted = 0;
        // grant transport
        MPI_Request grant_request = MPI_REQUEST_NULL;
        std::uint64_t grant_value = 0;  ///< send buffer of grant_request
        bool grant_pending = false;     ///< a newer grant is waiting for grant_request to complete
        bool grant_withheld = false;    ///< a grant is due, but the redirect limit is reached
        bool proxied_known = false;
    };

    /// Set by configure(), fixed afterwards.
    struct Limits {
        std::size_t window_credits = 0;             ///< credit window per peer, in credits
        std::size_t elements_per_credit = 1;        ///< elements one credit stands for, at most (1 or B)
        std::size_t max_num_redirect_elements = 0;  ///< window_credits * elements_per_credit * num_peers
    };

    // NOLINTBEGIN(*-easily-swappable-parameters)
    FlowController(MPI_Comm comm, int tag, std::size_t num_receive_slots)
        : comm_(comm), tag_(tag), receive_requests_(num_receive_slots, MPI_REQUEST_NULL),
          receive_buffers_(num_receive_slots, 0) {}
    // NOLINTEND(*-easily-swappable-parameters)

    FlowController(FlowController const&) = delete;
    FlowController& operator=(FlowController const&) = delete;

    /// Leaves \p other disabled, so that its destructor does not take part in quiesce(), which is collective.
    FlowController(FlowController&& other) noexcept
        : comm_(other.comm_),
          tag_(other.tag_),
          enabled_(other.enabled_),
          receive_requests_(std::move(other.receive_requests_)),
          receive_buffers_(std::move(other.receive_buffers_)),
          peers_(std::move(other.peers_)),
          pending_grants_(std::move(other.pending_grants_)),
          limits_(other.limits_),
          exact_redirect_limit_(other.exact_redirect_limit_),
          sum_proxied_in_credit_(other.sum_proxied_in_credit_),
          num_redirect_elements_buffered_(other.num_redirect_elements_buffered_),
          withheld_grants_(std::move(other.withheld_grants_)),
          grants_sent_(other.grants_sent_),
          grants_received_(other.grants_received_),
          num_oversize_passes_(other.num_oversize_passes_),
          num_grants_withheld_(other.num_grants_withheld_) {
        other.enabled_ = false;
        other.receive_requests_.clear();
        other.receive_buffers_.clear();
        other.peers_.clear();
    }

    FlowController& operator=(FlowController&&) = delete;

    ~FlowController() {
        if (!enabled_) {
            return;
        }
        quiesce();
        for (MPI_Request& request : receive_requests_) {
            if (request != MPI_REQUEST_NULL) {
                MPI_Cancel(&request);
                MPI_Wait(&request, MPI_STATUS_IGNORE);
                MPI_Request_free(&request);
            }
        }
    }

    /// Give every peer a window of \p num_buffers buffers of \p buffer_size elements, counted in elements or in
    /// buffers (\p count_buffers), and arm the grant receives. May be called again to change the peer count
    /// (IndirectionAdapter does), but only before the first message.
    // NOLINTNEXTLINE(*-easily-swappable-parameters)
    void configure(std::size_t num_buffers, std::size_t buffer_size, std::size_t num_peers, bool count_buffers) {
        if (num_buffers == 0) {
            return;
        }
        KASSERT(peers_.empty(), "flow control must be rationed before the first message");
        buffer_size = std::max<std::size_t>(buffer_size, 1);
        limits_.window_credits = count_buffers ? num_buffers : num_buffers * buffer_size;
        limits_.elements_per_credit = count_buffers ? buffer_size : 1;
        limits_.max_num_redirect_elements = num_window_elements() * std::max<std::size_t>(1, num_peers);
        if (!enabled_) {
            enabled_ = true;
            arm_receives();
        }
    }

    [[nodiscard]] bool enabled() const {
        return enabled_;
    }

    /// The window in elements: the payload one peer may have in flight towards this rank.
    [[nodiscard]] std::size_t num_window_elements() const {
        return limits_.window_credits * limits_.elements_per_credit;
    }

    /// The window in credits: one credit is an element or a buffer (see configure).
    [[nodiscard]] std::size_t window_credits() const {
        return limits_.window_credits;
    }

    /// Credits a buffer of \p elements elements costs: \p elements, or in buffers max(1, ceil(elements / B)).
    [[nodiscard]] std::size_t credits_for(std::size_t elements) const {
        if (limits_.elements_per_credit == 1) {
            return elements;
        }
        return std::max<std::size_t>(1,
                                     (elements + limits_.elements_per_credit - 1) / limits_.elements_per_credit);
    }

    /// Upper bound on num_redirect_elements_buffered_ + sum_proxied_in_credit_: the limit itself, since a grant on a
    /// proxied link is only issued if all of it fits (grant_if_due), or one window more without the exact limit.
    /// Only an oversize pass (has_credit), i.e. a buffer larger than half the window, can exceed it.
    [[nodiscard]] std::size_t redirect_high_water() const {
        return limits_.max_num_redirect_elements + (exact_redirect_limit_ ? 0 : num_window_elements());
    }

    /// Config::exact_redirect_limit. false: grant while below the limit, so the high water mark is the limit plus the
    /// one window of the grant that reaches it.
    void exact_redirect_limit(bool enable) {
        exact_redirect_limit_ = enable;
    }

    /// May a buffer of \p elements elements be sent to \p peer now? Normally only within the peer's credit. A buffer
    /// larger than half the window may overdraw it, as soon as any credit is left: the receiver tops the credit up
    /// only once at most half the window is outstanding, so with nothing in flight the credit can stay anywhere above
    /// half the window, and such a buffer would wait for a grant that never comes. The overdraft is bounded: the
    /// credit is then exhausted, so at most one buffer per peer exceeds the window, and the receiver grants as soon
    /// as it has received it. Buffers up to the local threshold are at most half the window (with two or more credit
    /// buffers), so only large messages (Config::allow_large_messages) take this path.
    [[nodiscard]] bool has_credit(PEID peer, std::size_t elements) {
        if (!enabled_) {
            return true;
        }
        Peer& state = peer_state(peer);
        auto const credit = out_credit(state);
        auto const needed = credits_for(elements);
        if (needed <= credit) {
            return true;
        }
        // counted in track_send: a buffer may be checked again and again while it waits for a send slot
        return credit > 0 && needed > limits_.window_credits / 2;
    }

    void track_send(PEID peer, std::size_t elements) {
        if (!enabled_) {
            return;
        }
        Peer& state = peer_state(peer);
        auto const credit = out_credit(state);
        auto const needed = credits_for(elements);
        if (needed > credit) {  // let through by has_credit as an oversize buffer
            num_oversize_passes_++;
        }
        state.out_sent += needed;
    }

    /// A buffer of \p elements elements from \p peer has been handled; grant more if due.
    void track_receive(PEID peer, std::size_t elements) {
        if (!enabled_) {
            return;
        }
        Peer& state = peer_state(peer);
        auto const outstanding_before = in_credit(state);
        state.in_received += credits_for(elements);
        if (state.proxied) {  // message from the peer may contain data that we have to forward
            // the granted credit is used up: what we forward of it is now counted as buffered (hold_redirected).
            // Only the credit this peer had outstanding: an oversize pass (has_credit) receives more than that.
            sum_proxied_in_credit_ -= (outstanding_before - in_credit(state)) * limits_.elements_per_credit;
        }
        grant_if_due(peer, state);
    }

    /// Redirected elements were merged into an outgoing buffer and count as buffered until sent.
    void hold_redirected(std::size_t elements) {
        num_redirect_elements_buffered_ += elements;
    }

    /// Redirected elements were sent (or discarded); send the grants withheld while the redirect limit was reached.
    void release_redirected(std::size_t elements) {
        KASSERT(num_redirect_elements_buffered_ >= elements, "redirect accounting underflowed");
        num_redirect_elements_buffered_ -= std::min(num_redirect_elements_buffered_, elements);
        if (!withheld_grants_.empty() &&
            num_redirect_elements_buffered_ + sum_proxied_in_credit_ < limits_.max_num_redirect_elements) {
            auto withheld = std::move(withheld_grants_);
            withheld_grants_.clear();
            for (PEID peer : withheld) {
                Peer& state = peer_state(peer);
                state.grant_withheld = false;
                grant_if_due(peer, state);
            }
        }
    }

    [[nodiscard]] std::size_t num_redirect_elements_buffered() const {
        return num_redirect_elements_buffered_;
    }

    /// Receive grants and send pending ones.
    void poll() {
        if (!enabled_) {
            return;
        }
        receive_grants();
        progress_grants();
    }

    void set_proxied(PEID peer, bool proxied) {
        if (!enabled_) {
            return;
        }
        Peer& state = peer_state(peer);
        if (state.proxied_known) {
            KASSERT(state.proxied == proxied, "proxied must not change for a peer");
            return;
        }
        state.proxied_known = true;
        state.proxied = proxied;
        if (proxied) {
            // the implicit initial window was granted before proxied was known
            sum_proxied_in_credit_ += in_credit(state) * limits_.elements_per_credit;
        }
    }

    [[nodiscard]] std::size_t num_grants_withheld() const {
        return num_grants_withheld_;
    }

    [[nodiscard]] std::size_t num_oversize_passes() const {
        return num_oversize_passes_;
    }

    [[nodiscard]] std::size_t num_grants_sent() const {
        return grants_sent_;
    }

    [[nodiscard]] std::size_t num_grants_received() const {
        return grants_received_;
    }

    /// Snapshot of all counters, for BufferedMessageQueue's stall tracer.
    [[nodiscard]] std::string describe() const {
        std::ostringstream out;
        out << "fc{enabled=" << enabled_ << " max_redirect=" << limits_.max_num_redirect_elements
            << " redirect_buffered=" << num_redirect_elements_buffered_
            << " sum_proxied_in_credit=" << sum_proxied_in_credit_ << " high_water=" << redirect_high_water()
            << " window=" << limits_.window_credits << " elements_per_credit=" << limits_.elements_per_credit
            << " grants_sent=" << grants_sent_
            << " grants_received=" << grants_received_ << " withheld=" << num_grants_withheld_
            << " withheld_list=" << withheld_grants_.size() << " pending_list=" << pending_grants_.size()
            << " oversize=" << num_oversize_passes_ << "}";
        for (auto const& entry : peers_) {
            Peer const& st = entry.second;
            out << "\n    peer " << entry.first << (st.proxied ? " PROXIED" : " DEST ") << " out_sent=" << st.out_sent
                << " out_allowed=" << st.out_allowed
                << " credit=" << out_credit(st)
                << " in_granted=" << st.in_granted << " in_received=" << st.in_received
                << (st.proxied_known ? "" : " PROXIED_UNKNOWN") << (st.grant_withheld ? " GRANT_WITHHELD" : "")
                << (st.grant_pending ? " GRANT_PENDING" : "")
                << (st.grant_request != MPI_REQUEST_NULL ? " GRANT_INFLIGHT" : "");
        }
        return out.str();
    }

    void reset_counters() {
        num_oversize_passes_ = 0;
        num_grants_withheld_ = 0;
    }

private:
    Peer& peer_state(PEID peer) {
        auto it = peers_.find(peer);
        if (it != peers_.end()) {
            return it->second;
        }
        // implicit initial window, identical on both ends
        Peer fresh;
        fresh.out_allowed = limits_.window_credits;
        fresh.in_granted = limits_.window_credits;
        return peers_.emplace(peer, fresh).first->second;
    }

    /// Outbound credit: what this rank may still send to \p state's peer; 0 after an oversize pass.
    [[nodiscard]] static std::size_t out_credit(Peer const& state) {
        return state.out_allowed - std::min(state.out_allowed, state.out_sent);
    }

    /// Inbound credit: what \p state's peer may still send this rank (granted, not yet received); 0 after an
    /// oversize pass.
    [[nodiscard]] static std::size_t in_credit(Peer const& state) {
        return state.in_granted - std::min(state.in_granted, state.in_received);
    }

    /// Grant once at least half the window has freed up. On a proxied link, withhold the grant unless all
    /// of it fits the redirect limit; release_redirected() retries it.
    void grant_if_due(PEID peer, Peer& state) {
        auto const new_in_granted = state.in_received + limits_.window_credits;
        if (new_in_granted <= state.in_granted) {
            return;
        }
        auto const freed = new_in_granted - state.in_granted;
        if (freed * 2 < limits_.window_credits) {
            return;
        }
        // the new outstanding credit is the whole window: after an oversize pass in_received exceeds the old
        // grant, and that excess was never credit. In elements, for the redirect limit.
        auto const added =
            (new_in_granted - std::max(state.in_granted, state.in_received)) * limits_.elements_per_credit;
        // a due grant on a proxied link is withheld unless all of it fits the redirect limit (or, without the exact
        // limit, unless the limit is not reached yet)
        auto const held = num_redirect_elements_buffered_ + sum_proxied_in_credit_;
        if (state.proxied && (exact_redirect_limit_ ? held + added > limits_.max_num_redirect_elements
                                                    : held >= limits_.max_num_redirect_elements)) {
            if (!state.grant_withheld) {
                state.grant_withheld = true;
                withheld_grants_.push_back(peer);
                num_grants_withheld_++;
            }
            return;
        }
        if (state.proxied) {
            sum_proxied_in_credit_ += added;
        }
        state.in_granted = new_in_granted;
        send_grant(peer, state);
        // Only a grant on a proxied link adds to what this rank may have to forward, so only those are checked
        // against the redirect high water. While an overdrawn buffer from a proxied peer (has_credit) is being
        // forwarded, the sum may exceed it, and a grant to another peer meanwhile is still correct.
        KASSERT(!state.proxied ||
                    num_redirect_elements_buffered_ + sum_proxied_in_credit_ <= redirect_high_water(),
                "redirect elements overshot their high-water mark: buffered=" << num_redirect_elements_buffered_
                                                                              << " credit=" << sum_proxied_in_credit_
                                                                              << " bound=" << redirect_high_water());
    }

    /// At most one grant per peer is in flight; a newer one waits in pending_grants_.
    void send_grant(PEID peer, Peer& state) {
        if (state.grant_request != MPI_REQUEST_NULL) {
            if (!state.grant_pending) {
                state.grant_pending = true;
                pending_grants_.push_back(peer);
            }
            return;
        }
        state.grant_value = static_cast<std::uint64_t>(state.in_granted);
        MPI_Isend(&state.grant_value, 1, MPI_UINT64_T, peer, tag_, comm_, &state.grant_request);
        grants_sent_++;
    }

    void progress_grants() {
        if (pending_grants_.empty()) {
            return;
        }
        std::size_t out = 0;
        for (std::size_t i = 0; i < pending_grants_.size(); ++i) {
            PEID peer = pending_grants_[i];
            Peer& state = peer_state(peer);
            if (state.grant_request != MPI_REQUEST_NULL) {
                int done = 0;
                MPI_Test(&state.grant_request, &done, MPI_STATUS_IGNORE);
                if (done == 0) {
                    pending_grants_[out++] = peer;
                    continue;
                }
                state.grant_request = MPI_REQUEST_NULL;
            }
            state.grant_pending = false;
            send_grant(peer, state);
        }
        pending_grants_.resize(out);
    }

    void receive_grants() {
        if (receive_requests_.empty()) {
            return;
        }
        int num_completed = 0;
        indices_.resize(receive_requests_.size());
        statuses_.resize(receive_requests_.size());
        MPI_Testsome(static_cast<int>(receive_requests_.size()), receive_requests_.data(), &num_completed,
                     indices_.data(), statuses_.data());
        if (num_completed == 0 || num_completed == MPI_UNDEFINED) {
            return;
        }
        for (int i = 0; i < num_completed; ++i) {
            int const slot = indices_[static_cast<std::size_t>(i)];
            PEID source = statuses_[static_cast<std::size_t>(i)].MPI_SOURCE;
            auto const value = static_cast<std::size_t>(receive_buffers_[static_cast<std::size_t>(slot)]);
            Peer& state = peer_state(source);
            // max: grants may arrive out of order
            state.out_allowed = std::max(state.out_allowed, value);
            grants_received_++;
            MPI_Start(&receive_requests_[static_cast<std::size_t>(slot)]);
        }
    }

    void arm_receives() {
        for (std::size_t i = 0; i < receive_requests_.size(); ++i) {
            MPI_Recv_init(&receive_buffers_[i], 1, MPI_UINT64_T, MPI_ANY_SOURCE, tag_, comm_,
                          &receive_requests_[i]);
            MPI_Start(&receive_requests_[i]);
        }
    }

    /// Wait until every grant sent has been received, so none is left unmatched when the queue is destroyed.
    /// Grants are not part of termination detection, so this runs its own sent == received allreduce.
    void quiesce() {
        std::size_t rounds = 0;
        while (true) {
#ifdef BRIEFKASTEN_STALL_TRACE
            if (++rounds % 1000 == 0 && std::getenv("BRIEFKASTEN_STALL_TRACE_SECONDS") != nullptr) {
                std::fprintf(stderr, "[bk-quiesce] round %zu sent=%zu received=%zu\n", rounds,
                             grants_sent_, grants_received_);
            }
#else
            (void)rounds;
#endif
            receive_grants();
            progress_grants();
            std::size_t outstanding = 0;
            for (auto& entry : peers_) {
                Peer& state = entry.second;
                if (state.grant_request != MPI_REQUEST_NULL) {
                    int done = 0;
                    MPI_Test(&state.grant_request, &done, MPI_STATUS_IGNORE);
                    if (done != 0) {
                        state.grant_request = MPI_REQUEST_NULL;
                    } else {
                        outstanding++;
                    }
                }
            }
            std::size_t local[3] = {grants_sent_, grants_received_, outstanding};
            std::size_t global[3] = {0, 0, 0};
            MPI_Allreduce(static_cast<void*>(local), static_cast<void*>(global), 3, MPI_UINT64_T, MPI_SUM,
                          comm_);
            if (global[0] == global[1] && global[2] == 0) {
                return;
            }
        }
    }

    MPI_Comm comm_;
    int tag_;
    bool enabled_ = false;
    std::vector<MPI_Request> receive_requests_;
    std::vector<std::uint64_t> receive_buffers_;
    std::vector<int> indices_;
    std::vector<MPI_Status> statuses_;
    std::unordered_map<PEID, Peer> peers_;
    std::vector<PEID> pending_grants_;
    Limits limits_;
    bool exact_redirect_limit_ = true;  ///< see exact_redirect_limit
    /// sum of (in_granted - in_received) * elements_per_credit over proxied peers: what they may still send us, in
    /// elements
    std::size_t sum_proxied_in_credit_ = 0;
    /// received from proxied peers, merged for forwarding, not yet sent
    std::size_t num_redirect_elements_buffered_ = 0;
    std::vector<PEID> withheld_grants_;
    std::size_t grants_sent_ = 0;
    std::size_t grants_received_ = 0;
    std::size_t num_oversize_passes_ = 0;
    std::size_t num_grants_withheld_ = 0;
};

}  // namespace briefkasten::internal
