// Copyright (c) 2021-2025 Tim Niklas Uhl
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

#include <array>
#include <mpi.h>
#include <algorithm>
#include <concepts>
#include <cstddef>
#include <kamping/environment.hpp>
#include <kamping/mpi_datatype.hpp>
#include <kassert/kassert.hpp>
#include <optional>
#include <utility>
#include <vector>

#include "./concepts.hpp"
#include "./receiver.hpp"
#include "./sender.hpp"
#include "./termination_counter.hpp"

namespace briefkasten {

static constexpr std::size_t DEFAULT_POLL_SKIP_THRESHOLD = 100;

enum class TerminationState : std::uint8_t { active, trying_termination, terminated };

template <MPIType T,
          MPIBuffer<T> MessageContainer = std::vector<T>,
          MPIBuffer<T> ReceiveBufferContainer = std::vector<T>,
          template <typename> typename Receiver = PersistentReceiver>
class MessageQueue {
public:
    MessageQueue(MPI_Comm comm,
                 size_t num_request_slots,
                 size_t reserved_receive_buffer_size,  // NOLINT(*-easily-swappable-parameters)
                 size_t send_backlog_capacity = 0)

        : comm_(comm),
          termination_(comm),
          sender_(comm, num_request_slots, send_backlog_capacity),
          receiver_(comm, SMALL_MESSAGE_TAG, termination_, num_request_slots, reserved_receive_buffer_size),
          large_message_receiver_(comm, LARGE_MESSAGE_TAG, termination_),
          reserved_receive_buffer_size_(reserved_receive_buffer_size) {
        MPI_Comm_rank(comm_, &rank_);
        MPI_Comm_size(comm_, &size_);

        // ensure that we build the datatype as early as possible
        // cast to void to silence nodiscard warning
        static_cast<void>(kamping::mpi_datatype<T>());
    }
    ~MessageQueue() = default;

    MessageQueue(MessageQueue const&) = delete;

    MessageQueue(MessageQueue&& other) noexcept
        : comm_(other.comm_),
          SMALL_MESSAGE_TAG(other.SMALL_MESSAGE_TAG),
          LARGE_MESSAGE_TAG(other.LARGE_MESSAGE_TAG),
          termination_(std::move(other.termination_)),
          sender_(std::move(other.sender_)),
          receiver_(std::move(other.receiver_)),
          large_message_receiver_(other.large_message_receiver_),
          reserved_receive_buffer_size_(other.reserved_receive_buffer_size_),
          rank_(other.rank_),
          size_(other.size_),
          allow_large_messages_(other.allow_large_messages_),
          termination_state_(other.termination_state_),
          synchronous_mode_(other.synchronous_mode_),
          poll_count_(other.poll_count_),
          num_polls_(other.num_polls_),
          num_unproductive_polls_(other.num_unproductive_polls_) {
        receiver_.rebind_termination_counter(termination_);
        large_message_receiver_.rebind_termination_counter(termination_);
    }

    MessageQueue& operator=(MessageQueue const& other) = delete;

    MessageQueue& operator=(MessageQueue&& other) noexcept {
        comm_ = other.comm_;
        SMALL_MESSAGE_TAG = other.SMALL_MESSAGE_TAG;
        LARGE_MESSAGE_TAG = other.LARGE_MESSAGE_TAG;
        termination_ = std::move(other.termination_);
        sender_ = std::move(other.sender_);
        receiver_ = std::move(other.receiver_);
        large_message_receiver_ = std::move(other.large_message_receiver_);
        reserved_receive_buffer_size_ = other.reserved_receive_buffer_size_;
        rank_ = other.rank_;
        size_ = other.size_;
        allow_large_messages_ = other.allow_large_messages_;
        termination_state_ = other.termination_state_;
        synchronous_mode_ = other.synchronous_mode_;
        poll_count_ = other.poll_count_;
        num_polls_ = other.num_polls_;
        num_unproductive_polls_ = other.num_unproductive_polls_;
        receiver_.rebind_termination_counter(termination_);
        large_message_receiver_.rebind_termination_counter(termination_);
    }

    /// Post a message to the message queue
    /// Posting a message may fail if the message box is full and no send slots are available.
    /// @return an optional containing the request id if the message was successfully posted, otherwise nullopt
    auto post_message(MessageContainer&& message, PEID receiver) -> std::optional<std::size_t> {
        int tag = SMALL_MESSAGE_TAG;
        if (message.size() > reserved_receive_buffer_size_) {
            if (!allow_large_messages_) {
                throw std::runtime_error{"Large messages not allowed, enable them using allow_large_messages"};
            }
            tag = LARGE_MESSAGE_TAG;
        }
        std::optional<std::size_t> receipt = sender_.enqueue_for_sending(std::move(message), receiver, tag);
        if (receipt.has_value()) {
            termination_.track_send();
        }
        return receipt;
    }

    /// For single element messages
    auto post_message(T message, PEID receiver) -> std::optional<std::size_t> {
        MessageContainer message_vector{std::move(message)};
        return post_message(std::move(message_vector), receiver);
    }

    auto poll(MessageHandler<T, MessageContainer> auto&& on_message) -> std::optional<std::pair<bool, bool>> {
        return poll(on_message, [](std::size_t) {});
    }

    auto poll(MessageHandler<T, MessageContainer> auto&& on_message,
              SendFinishedCallback<MessageContainer> auto&& on_finished_sending)
        -> std::optional<std::pair<bool, bool>> {
        num_polls_++;
        bool received_large_message = false;
        if (allow_large_messages_) {
            received_large_message =
                large_message_receiver_.probe_for_one_message(std::forward<decltype(on_message)>(on_message));
        }
        bool received_something =
            receiver_.probe_for_messages(std::forward<decltype(on_message)>(on_message)) || received_large_message;
        if (received_something) {
            reactivate();
        }
        bool send_finished_something =
            sender_.progress_sending(std::forward<decltype(on_finished_sending)>(on_finished_sending));
        if (send_finished_something || received_something) {
            return std::pair{send_finished_something, received_something};
        }
        num_unproductive_polls_++;
        return std::nullopt;
    }

    auto poll_throttled(MessageHandler<T, MessageContainer> auto&& on_message,
                        SendFinishedCallback<MessageContainer> auto&& on_finished_sending,
                        std::size_t poll_skip_threshold = DEFAULT_POLL_SKIP_THRESHOLD)
        -> std::optional<std::pair<bool, bool>> {
        if (poll_count_++ % poll_skip_threshold == 0) {
            return poll(std::forward<decltype(on_message)>(on_message),
                        std::forward<decltype(on_finished_sending)>(on_finished_sending));
        }
        return std::nullopt;
    }

    auto poll_throttled(MessageHandler<T, MessageContainer> auto&& on_message,
                        std::size_t poll_skip_threshold = DEFAULT_POLL_SKIP_THRESHOLD) {
        return poll_throttled(std::forward<decltype(on_message)>(on_message), [](std::size_t) {}, poll_skip_threshold);
    }

    void reactivate() {
        if (synchronous_mode_) {
            return;
        }
        termination_state_ = TerminationState::active;
    }

    [[nodiscard]] bool terminate(MessageHandler<T, MessageContainer> auto&& on_message,
                                 SendFinishedCallback<MessageContainer> auto&& on_finished_sending,
                                 std::invocable<> auto&& before_next_message_counting_round_hook,
                                 std::invocable<> auto&& progress_hook,
                                 std::invocable<> auto&& additional_counts,
                                 std::invocable<> auto&& send_wait_hook) {
        num_terminate_calls_++;
        termination_state_ = TerminationState::trying_termination;
        while (true) {
            // Counted here rather than at start_message_counting: this loop can abort (below) before
            // ever launching an allreduce, and the hook has ALREADY run by then. Under IndirectionAdapter
            // the hook is what drains the sibling hop's buffers, so this -- not num_termination_rounds --
            // is the number that multiplies the proxy's forced flushes.
            num_termination_drains_++;
            before_next_message_counting_round_hook();
            if (termination_state_ == TerminationState::active) {
                return false;
            }
            {
                auto const wait_start = MPI_Wtime();
                auto const polls_before = num_polls_;
                send_wait_outstanding_ += sender_.outstanding_sends();
                poll_until_no_outstanding_sends(std::forward<decltype(on_message)>(on_message),
                                                std::forward<decltype(on_finished_sending)>(on_finished_sending),
                                                [&] {
                                                    send_wait_hook();
                                                    return termination_state_ == TerminationState::active;
                                                });
                send_wait_time_ += MPI_Wtime() - wait_start;
                send_wait_polls_ += num_polls_ - polls_before;
            }
            if (termination_state_ == TerminationState::active) {
                return false;
            }
            // additional_counts() contributes the caller's own not-yet-handed-to-MPI payload (BufferedMessageQueue's
            // aggregation buffers) to the counting round. It used to also fold a sibling queue's buffer counts in, back
            // when IndirectionAdapter ran one queue per hop; that is gone with the two-hop collapse.
            auto const count_start = MPI_Wtime();
            auto const count_polls_before = num_polls_;
            termination_.start_message_counting(additional_counts());
            // poll at least once, so we don't miss any messages
            // if the the message box is empty upon calling this function
            // we never get to poll if message counting finishes instantly
            do {  // NOLINT(*-avoid-do-while)
                poll(std::forward<decltype(on_message)>(on_message),
                     std::forward<decltype(on_finished_sending)>(on_finished_sending));
                progress_hook();
                if (termination_state_ == TerminationState::active) {
                    return false;
                }
            } while (!termination_.message_counting_finished());
            count_wait_time_ += MPI_Wtime() - count_start;
            count_wait_polls_ += num_polls_ - count_polls_before;
            if (termination_.terminated()) {
                termination_state_ = TerminationState::terminated;
                return true;
            }
        }
    }

    [[nodiscard]] bool terminate(MessageHandler<T, MessageContainer> auto&& on_message,
                                 std::invocable<> auto&& before_next_message_counting_round_hook) {
        return terminate(
            std::forward<decltype(on_message)>(on_message), [](std::size_t) {},
            std::forward<decltype(before_next_message_counting_round_hook)>(before_next_message_counting_round_hook),
            []() {}, []() { return internal::MessageCounter{.send = 0, .receive = 0}; }, []() {});
    }

    bool terminate(MessageHandler<T, MessageContainer> auto&& on_message) {
        return terminate(on_message, [] {});
    }

    /// if this mode is active, no incoming messages will cancel the termination process
    /// this allows using the queue as a somewhat async sparse-all-to-all
    void synchronous_mode(bool use_it = true) {
        synchronous_mode_ = use_it;
    }

    [[nodiscard]] size_t reserved_receive_buffer_size() const {
        return reserved_receive_buffer_size_;
    }

    void resize_receive_buffers(std::size_t new_size, MessageHandler<T, MessageContainer> auto&& on_message) {
        receiver_.resize_buffers(new_size, std::forward<decltype(on_message)>(on_message));
        reserved_receive_buffer_size_ = new_size;
    }

    void allow_large_messages(bool allow = true) {
        allow_large_messages_ = allow;
    }

    [[nodiscard]] bool large_messages_allowed() const {
        return allow_large_messages_;
    }

    [[nodiscard]] PEID rank() const {
        return rank_;
    }

    [[nodiscard]] PEID size() const {
        return size_;
    }

    [[nodiscard]] MPI_Comm communicator() const {
        return comm_;
    }

    [[nodiscard]] bool has_send_capacity() const {
        return sender_.has_capacity();
    }

    void set_send_backlog_capacity(std::size_t send_backlog_capacity) {
        sender_.set_send_backlog_capacity(send_backlog_capacity);
    }

    [[nodiscard]] TerminationState termination_state() const {
        return termination_state_;
    }

    /// Snapshot of the locally tracked send/receive counts, for folding into a joint termination round.
    [[nodiscard]] internal::MessageCounter message_counts() const {
        return termination_.local_counts();
    }

    /// Calls to \ref poll, and the subset of them that neither received a message nor completed a send.
    /// A slow phase whose work counters are unchanged but whose unproductive-poll count has risen was spent
    /// waiting on the transport, not doing more work.
    [[nodiscard]] std::size_t num_polls() const {
        return num_polls_;
    }

    [[nodiscard]] std::size_t num_unproductive_polls() const {
        return num_unproductive_polls_;
    }

    /// Receive (re-)arms issued by the small-message receiver over its lifetime; see \ref
    /// internal::ReceiveArmCounter. Not reset by \ref reset_counters.
    [[nodiscard]] std::size_t num_receive_arms() const {
        return receiver_.num_receive_arms();
    }

    /// Receive nesting on the small-message receiver; see \ref internal::ReceiveNestingCounter. Per-phase.
    [[nodiscard]] std::size_t max_probe_depth() const {
        return receiver_.max_probe_depth();
    }

    [[nodiscard]] std::size_t num_nested_probes() const {
        return receiver_.num_nested_probes();
    }

    [[nodiscard]] std::size_t max_disarmed_slots() const {
        return receiver_.max_disarmed_slots();
    }

    [[nodiscard]] std::size_t num_half_deaf_probes() const {
        return receiver_.num_half_deaf_probes();
    }

    [[nodiscard]] std::size_t num_deaf_probes() const {
        return receiver_.num_deaf_probes();
    }

    [[nodiscard]] std::size_t num_immediate_sends() const {
        return sender_.num_immediate_sends();
    }

    [[nodiscard]] std::size_t num_backlogged_sends() const {
        return sender_.num_backlogged_sends();
    }

    [[nodiscard]] std::size_t num_send_capacity_misses() const {
        return sender_.num_send_capacity_misses();
    }

    [[nodiscard]] std::size_t peak_send_backlog() const {
        return sender_.peak_send_backlog();
    }

    /// Resets the per-phase counters. \ref num_receive_arms is deliberately excluded: it tracks a
    /// transport-side resource that is itself never reset.
    void reset_counters() {
        num_polls_ = 0;
        num_unproductive_polls_ = 0;
        num_terminate_calls_ = 0;
        num_termination_drains_ = 0;
        sender_.reset_counters();
        receiver_.reset_nesting_counters();
    }

    [[nodiscard]] std::size_t num_termination_rounds() const {
        return termination_.num_termination_rounds();
    }

    /// Times the *application* called \ref terminate. Each call that returns false is a termination
    /// attempt aborted by an arriving message, and the caller then does more work and tries again.
    [[nodiscard]] std::size_t num_terminate_calls() const {
        return num_terminate_calls_;
    }

    /// Iterations of terminate's counting loop, i.e. how often \p before_next_message_counting_round_hook
    /// ran. Strictly >= \ref num_termination_rounds, which only counts rounds that got as far as
    /// launching an allreduce -- an attempt aborted by an arriving message runs the hook and returns
    /// without ever counting a round.
    [[nodiscard]] std::size_t num_termination_drains() const {
        return num_termination_drains_;
    }

private:
    void poll_until_no_outstanding_sends(
        MessageHandler<T, MessageContainer> auto&& on_message,
        SendFinishedCallback<MessageContainer> auto&& on_finished_sending,
        std::predicate<> auto&& should_stop_polling = [] { return false; }) {
        while (sender_.outstanding_sends() > 0) {
            poll(std::forward<decltype(on_message)>(on_message),
                 std::forward<decltype(on_finished_sending)>(on_finished_sending));
            if (should_stop_polling()) {
                return;
            }
        }
    }

    MPI_Comm comm_;
    int SMALL_MESSAGE_TAG = kamping::Environment<>::tag_upper_bound() - 1;
    int LARGE_MESSAGE_TAG = kamping::Environment<>::tag_upper_bound() - 2;
    internal::TerminationCounter termination_;
    Sender<MessageContainer> sender_;
    Receiver<ReceiveBufferContainer> receiver_;
    AllocatingProbeReceiver<ReceiveBufferContainer> large_message_receiver_;
    size_t reserved_receive_buffer_size_;
    PEID rank_ = 0;
    PEID size_ = 0;
    bool allow_large_messages_ = false;
    TerminationState termination_state_ = TerminationState::active;
    bool synchronous_mode_ = false;
    std::size_t poll_count_ = 0;
    std::size_t num_terminate_calls_ = 0;
    std::size_t num_termination_drains_ = 0;
    std::size_t num_polls_ = 0;
    std::size_t num_unproductive_polls_ = 0;
    // diag/sender-test-some: where terminate() spends its time
    double send_wait_time_ = 0.0;
    double count_wait_time_ = 0.0;
    std::size_t send_wait_polls_ = 0;
    std::size_t count_wait_polls_ = 0;
    std::size_t send_wait_outstanding_ = 0;

public:
    /// [time waiting for outstanding sends, time in counting rounds] in terminate(), seconds
    [[nodiscard]] std::pair<double, double> terminate_wait_times() const {
        return {send_wait_time_, count_wait_time_};
    }
    /// [polls waiting for outstanding sends, polls in counting rounds, sends outstanding when a send wait started]
    [[nodiscard]] std::array<std::size_t, 3> terminate_wait_counts() const {
        return {send_wait_polls_, count_wait_polls_, send_wait_outstanding_};
    }
};

}  // namespace briefkasten
