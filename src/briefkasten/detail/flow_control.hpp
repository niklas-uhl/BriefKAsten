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
#include <deque>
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
/// Per peer, all counts are totals in elements (not buffers, because a proxy re-aggregates what it forwards):
///   - sender:   may send a buffer of n elements iff n <= out_allowed - out_sent.
///   - receiver: keeps in_granted - in_received <= window and sends a grant carrying in_granted
///               whenever at least half a window has freed up.
///
/// Grants carry totals, so a stale or reordered grant is harmless (the sender takes the max), and a grant
/// due while another is in flight is merged into the next one. The initial window is implicit: every rank
/// derives the same value from the config, so start-up needs no messages. Grants use their own tag and are
/// not counted by termination detection.
///
/// Redirection: buffers from a proxied peer (one this rank is the proxy for) may contain messages this rank has to
/// forward. To such peers it only grants if num_redirect_elements_buffered_ + sum_proxied_in_credit_ plus the grant
/// stays within max_num_redirect_elements, i.e. it never allows more than it can forward. This is what keeps the
/// receive handler from blocking.
///
/// Receiver budget (configure with budget_elements > 0, direct sending only): per-peer windows bound what one sender
/// may have in flight to a rank, but not what all of them together may, p - 1 windows, which is what floods a rank
/// that is not polling. With a budget there is no initial window. A sender asks for credit for the buffers it has
/// parked (request_credit), on the grant tag, uncredited; the receiver queues the requests and grants each one in
/// full, in arrival order, while the sum of its outstanding credit stays within the budget (a request larger than
/// the budget is granted once nothing is outstanding). Every grant is backed by parked buffers, so it is used and
/// comes back as soon as the sender polls; nothing waits for credit that is hoarded. Requests carry totals, like
/// grants.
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
        // credit requests (receiver budget only)
        std::size_t out_requested = 0;  ///< highest total this rank asked the peer for
        std::size_t in_requested = 0;   ///< highest total the peer asked this rank for
        MPI_Request request_request = MPI_REQUEST_NULL;
        std::uint64_t request_value = 0;  ///< send buffer of request_request
        bool request_pending = false;     ///< a newer request is waiting for request_request to complete
        bool request_queued = false;      ///< in request_queue_
        bool request_deferred = false;    ///< waited in request_queue_ for budget
    };

    /// Set by configure(), fixed afterwards.
    struct Limits {
        std::size_t num_window_elements = 0;        ///< credit per peer
        std::size_t max_num_redirect_elements = 0;  ///< num_window_elements * num_peers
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
          pending_requests_(std::move(other.pending_requests_)),
          request_queue_(std::move(other.request_queue_)),
          limits_(other.limits_),
          budget_elements_(other.budget_elements_),
          budget_outstanding_(other.budget_outstanding_),
          peak_budget_outstanding_(other.peak_budget_outstanding_),
          exact_redirect_limit_(other.exact_redirect_limit_),
          sum_proxied_in_credit_(other.sum_proxied_in_credit_),
          num_redirect_elements_buffered_(other.num_redirect_elements_buffered_),
          withheld_grants_(std::move(other.withheld_grants_)),
          grants_sent_(other.grants_sent_),
          grants_received_(other.grants_received_),
          requests_sent_(other.requests_sent_),
          requests_received_(other.requests_received_),
          num_requests_deferred_(other.num_requests_deferred_),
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

    /// Give every peer a window of \p num_window_elements and arm the grant receives. May be called again to
    /// change the peer count (IndirectionAdapter does), but only before the first message. \p budget_elements > 0:
    /// receiver budget (see the class comment) instead of an initial window, which then only caps one request.
    void configure(std::size_t num_window_elements, std::size_t num_peers, std::size_t budget_elements = 0) {
        if (num_window_elements == 0) {
            return;
        }
        KASSERT(peers_.empty(), "flow control must be rationed before the first message");
        limits_.num_window_elements = num_window_elements;
        limits_.max_num_redirect_elements = num_window_elements * std::max<std::size_t>(1, num_peers);
        budget_elements_ = budget_elements;
        if (!enabled_) {
            enabled_ = true;
            arm_receives();
        }
    }

    [[nodiscard]] bool enabled() const {
        return enabled_;
    }

    [[nodiscard]] std::size_t num_window_elements() const {
        return limits_.num_window_elements;
    }

    [[nodiscard]] bool budget_enabled() const {
        return enabled_ && budget_elements_ > 0;
    }

    /// Upper bound on num_redirect_elements_buffered_ + sum_proxied_in_credit_: the limit itself, since a grant on a
    /// proxied link is only issued if all of it fits (grant_if_due), or one window more without the exact limit.
    /// Only an oversize pass (has_credit), i.e. a buffer larger than half the window, can exceed it.
    [[nodiscard]] std::size_t redirect_high_water() const {
        return limits_.max_num_redirect_elements + (exact_redirect_limit_ ? 0 : limits_.num_window_elements);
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
        if (elements <= credit) {
            return true;
        }
        if (budget_elements_ > 0) {
            return false;  // grants cover whole parked buffers, so no buffer needs an overdraft
        }
        // counted in track_send: a buffer may be checked again and again while it waits for a send slot
        return credit > 0 && elements > limits_.num_window_elements / 2;
    }

    void track_send(PEID peer, std::size_t elements) {
        if (!enabled_) {
            return;
        }
        Peer& state = peer_state(peer);
        auto const credit = out_credit(state);
        if (elements > credit) {  // let through by has_credit as an oversize buffer
            num_oversize_passes_++;
        }
        state.out_sent += elements;
    }

    /// A buffer of \p elements elements from \p peer has been handled; grant more if due.
    void track_receive(PEID peer, std::size_t elements) {
        if (!enabled_) {
            return;
        }
        Peer& state = peer_state(peer);
        auto const outstanding_before = in_credit(state);
        if (budget_elements_ > 0) {
            KASSERT(elements <= outstanding_before, "rank " << peer << " sent " << elements
                                                            << " elements on a credit of " << outstanding_before);
            state.in_received += elements;
            budget_outstanding_ -= std::min(outstanding_before, elements);
            serve_requests();
            return;
        }
        state.in_received += elements;
        if (state.proxied) {  // message from the peer may contain data that we have to forward
            // the granted credit is used up: what we forward of it is now counted as buffered (hold_redirected).
            // Only the credit this peer had outstanding: an oversize pass (has_credit) receives more than that.
            sum_proxied_in_credit_ -= outstanding_before - in_credit(state);
        }
        grant_if_due(peer, state);
    }

    /// Receiver budget: ask \p peer for credit for \p elements more than this rank has sent it. Only for buffers
    /// that are parked and stay parked until the credit comes, so every grant is used.
    void request_credit(PEID peer, std::size_t elements) {
        Peer& state = peer_state(peer);
        auto const wanted = state.out_sent + elements;
        if (wanted <= state.out_allowed || wanted <= state.out_requested) {
            return;
        }
        state.out_requested = wanted;
        send_request(peer, state);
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
        progress_requests();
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
        KASSERT(!proxied || budget_elements_ == 0, "the receiver budget is for direct sending only");
        if (proxied) {
            // the implicit initial window was granted before proxied was known
            sum_proxied_in_credit_ += in_credit(state);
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

    [[nodiscard]] std::size_t num_requests_sent() const {
        return requests_sent_;
    }

    /// Requests that could not be granted on arrival and waited for budget.
    [[nodiscard]] std::size_t num_requests_deferred() const {
        return num_requests_deferred_;
    }

    /// Highest total credit outstanding at once under the receiver budget, in elements.
    [[nodiscard]] std::size_t peak_budget_outstanding() const {
        return peak_budget_outstanding_;
    }

    /// Snapshot of all counters, for BufferedMessageQueue's stall tracer.
    [[nodiscard]] std::string describe() const {
        std::ostringstream out;
        out << "fc{enabled=" << enabled_ << " max_redirect=" << limits_.max_num_redirect_elements
            << " redirect_buffered=" << num_redirect_elements_buffered_
            << " sum_proxied_in_credit=" << sum_proxied_in_credit_ << " high_water=" << redirect_high_water()
            << " window=" << limits_.num_window_elements << " grants_sent=" << grants_sent_
            << " grants_received=" << grants_received_ << " withheld=" << num_grants_withheld_
            << " withheld_list=" << withheld_grants_.size() << " pending_list=" << pending_grants_.size()
            << " oversize=" << num_oversize_passes_ << " budget=" << budget_elements_
            << " budget_outstanding=" << budget_outstanding_ << " requests_sent=" << requests_sent_
            << " requests_received=" << requests_received_ << " request_queue=" << request_queue_.size() << "}";
        for (auto const& entry : peers_) {
            Peer const& st = entry.second;
            out << "\n    peer " << entry.first << (st.proxied ? " PROXIED" : " DEST ") << " out_sent=" << st.out_sent
                << " out_allowed=" << st.out_allowed
                << " credit=" << out_credit(st)
                << " in_granted=" << st.in_granted << " in_received=" << st.in_received
                << (st.proxied_known ? "" : " PROXIED_UNKNOWN") << (st.grant_withheld ? " GRANT_WITHHELD" : "")
                << (st.grant_pending ? " GRANT_PENDING" : "")
                << (st.grant_request != MPI_REQUEST_NULL ? " GRANT_INFLIGHT" : "") << " out_requested=" << st.out_requested
                << " in_requested=" << st.in_requested << (st.request_queued ? " REQUEST_QUEUED" : "");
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
        // implicit initial window, identical on both ends; none under the receiver budget
        Peer fresh;
        auto const initial = budget_elements_ > 0 ? 0 : limits_.num_window_elements;
        fresh.out_allowed = initial;
        fresh.in_granted = initial;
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
        auto const new_in_granted = state.in_received + limits_.num_window_elements;
        if (new_in_granted <= state.in_granted) {
            return;
        }
        auto const freed = new_in_granted - state.in_granted;
        if (freed * 2 < limits_.num_window_elements) {
            return;
        }
        // the new outstanding credit is the whole window: after an oversize pass in_received exceeds the old
        // grant, and that excess was never credit
        auto const added = new_in_granted - std::max(state.in_granted, state.in_received);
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

    /// Grant queued requests in arrival order while the budget allows. The head waits for budget rather than being
    /// overtaken, so a large request is not starved by small ones.
    void serve_requests() {
        while (!request_queue_.empty()) {
            PEID peer = request_queue_.front();
            Peer& state = peer_state(peer);
            auto const want = state.in_requested - std::min(state.in_requested, state.in_granted);
            // the requester's own outstanding credit does not block it: whatever of it is left is too small for its
            // next buffer, and it only comes back with that buffer
            auto const others = budget_outstanding_ - std::min(budget_outstanding_, in_credit(state));
            if (want > 0 && others > 0 && budget_outstanding_ + want > budget_elements_) {
                if (!state.request_deferred) {
                    state.request_deferred = true;
                    num_requests_deferred_++;
                }
                return;
            }
            request_queue_.pop_front();
            state.request_queued = false;
            state.request_deferred = false;
            if (want == 0) {
                continue;
            }
            state.in_granted = state.in_requested;
            budget_outstanding_ += want;
            peak_budget_outstanding_ = std::max(peak_budget_outstanding_, budget_outstanding_);
            send_grant(peer, state);
        }
    }

    void on_request(PEID peer, std::size_t value) {
        Peer& state = peer_state(peer);
        state.in_requested = std::max(state.in_requested, value);
        if (!state.request_queued && state.in_requested > state.in_granted) {
            state.request_queued = true;
            request_queue_.push_back(peer);
        }
    }

    /// At most one request per peer is in flight; a newer one waits in pending_requests_.
    void send_request(PEID peer, Peer& state) {
        if (state.request_request != MPI_REQUEST_NULL) {
            if (!state.request_pending) {
                state.request_pending = true;
                pending_requests_.push_back(peer);
            }
            return;
        }
        state.request_value = REQUEST_BIT | static_cast<std::uint64_t>(state.out_requested);
        MPI_Isend(&state.request_value, 1, MPI_UINT64_T, peer, tag_, comm_, &state.request_request);
        requests_sent_++;
    }

    void progress_requests() {
        if (pending_requests_.empty()) {
            return;
        }
        std::size_t out = 0;
        for (std::size_t i = 0; i < pending_requests_.size(); ++i) {
            PEID peer = pending_requests_[i];
            Peer& state = peer_state(peer);
            if (state.request_request != MPI_REQUEST_NULL) {
                int done = 0;
                MPI_Test(&state.request_request, &done, MPI_STATUS_IGNORE);
                if (done == 0) {
                    pending_requests_[out++] = peer;
                    continue;
                }
                state.request_request = MPI_REQUEST_NULL;
            }
            state.request_pending = false;
            send_request(peer, state);
        }
        pending_requests_.resize(out);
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
            auto const raw = receive_buffers_[static_cast<std::size_t>(slot)];
            MPI_Start(&receive_requests_[static_cast<std::size_t>(slot)]);
            if ((raw & REQUEST_BIT) != 0) {
                on_request(source, static_cast<std::size_t>(raw & ~REQUEST_BIT));
                requests_received_++;
                continue;
            }
            Peer& state = peer_state(source);
            // max: grants may arrive out of order
            state.out_allowed = std::max(state.out_allowed, static_cast<std::size_t>(raw));
            grants_received_++;
        }
        if (!request_queue_.empty()) {
            serve_requests();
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
            progress_requests();
            std::size_t outstanding = 0;
            for (auto& entry : peers_) {
                Peer& state = entry.second;
                for (MPI_Request* request : {&state.grant_request, &state.request_request}) {
                    if (*request != MPI_REQUEST_NULL) {
                        int done = 0;
                        MPI_Test(request, &done, MPI_STATUS_IGNORE);
                        if (done != 0) {
                            *request = MPI_REQUEST_NULL;
                        } else {
                            outstanding++;
                        }
                    }
                }
            }
            std::size_t local[3] = {grants_sent_ + requests_sent_, grants_received_ + requests_received_,
                                    outstanding};
            std::size_t global[3] = {0, 0, 0};
            MPI_Allreduce(static_cast<void*>(local), static_cast<void*>(global), 3, MPI_UINT64_T, MPI_SUM,
                          comm_);
            if (global[0] == global[1] && global[2] == 0) {
                return;
            }
        }
    }

    /// marks a request on the grant tag; grants and requests are totals, far below 2^63
    static constexpr std::uint64_t REQUEST_BIT = std::uint64_t{1} << 63;

    MPI_Comm comm_;
    int tag_;
    bool enabled_ = false;
    std::vector<MPI_Request> receive_requests_;
    std::vector<std::uint64_t> receive_buffers_;
    std::vector<int> indices_;
    std::vector<MPI_Status> statuses_;
    std::unordered_map<PEID, Peer> peers_;
    std::vector<PEID> pending_grants_;
    std::vector<PEID> pending_requests_;
    std::deque<PEID> request_queue_;  ///< requests waiting for budget, in arrival order
    Limits limits_;
    std::size_t budget_elements_ = 0;  ///< receiver budget, 0: off
    std::size_t budget_outstanding_ = 0;  ///< sum of in_granted - in_received under the receiver budget
    std::size_t peak_budget_outstanding_ = 0;
    bool exact_redirect_limit_ = true;  ///< see exact_redirect_limit
    /// sum of in_granted - in_received over proxied peers: what they may still send us, in elements
    std::size_t sum_proxied_in_credit_ = 0;
    /// received from proxied peers, merged for forwarding, not yet sent
    std::size_t num_redirect_elements_buffered_ = 0;
    std::vector<PEID> withheld_grants_;
    std::size_t grants_sent_ = 0;
    std::size_t grants_received_ = 0;
    std::size_t requests_sent_ = 0;
    std::size_t requests_received_ = 0;
    std::size_t num_requests_deferred_ = 0;
    std::size_t num_oversize_passes_ = 0;
    std::size_t num_grants_withheld_ = 0;
};

}  // namespace briefkasten::internal
