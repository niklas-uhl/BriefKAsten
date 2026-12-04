#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <kamping/collectives/allreduce.hpp>
#include <kamping/communicator.hpp>

#include <algorithm>
#include <random>
#include <vector>

#include "briefkasten/aggregators.hpp"
#include "briefkasten/grid_indirection.hpp"
#include "briefkasten/indirection.hpp"
#include "briefkasten/queue_builder.hpp"

namespace {
constexpr std::size_t NUM_LOCAL_ELEMENTS = 200'000;

/// An all-to-all over a redirecting grid, driven to completion and checked for exact delivery.
///
/// Exact delivery is the point. Redirected payload that has been received but not yet forwarded is counted as
/// received and not as sent, so a termination protocol that looks only at the buffer balance can fire while
/// data is still sitting in a proxy's buffer -- silent message loss, invisible at verify-level 0, and the
/// same class of bug as the grid_alltoallv data loss. A global count that comes up short is what catches it.
struct Outcome {
    std::size_t received = 0;
    std::size_t parked_for_credit = 0;
    std::size_t redirect_buffer_stalls = 0;
    std::size_t overflow_capacity_waits = 0;
    std::size_t drain_capacity_waits = 0;
    std::size_t grants_sent = 0;
    std::size_t credit_requests_sent = 0;
    std::size_t credit_requests_deferred = 0;
    std::size_t pending_at_end = 0;
    bool flow_control = false;
};

template <typename Queue, typename Buffered>
Outcome exchange(kamping::Communicator<> const& comm, Queue& queue, Buffered const& q, std::vector<int>& data,
                 bool poll_while_posting, std::size_t flush_every) {
    Outcome outcome;
    auto on_message = [&](auto envelope) {
        for (auto value : envelope.message) {
            EXPECT_EQ(value, comm.rank_signed());
            outcome.received++;
        }
    };
    std::size_t posted = 0;
    for (auto& element : data) {
        queue.post_message_blocking(element, element, on_message);
        if (poll_while_posting) {
            queue.poll_throttled(on_message);
        }
        // partially filled buffers sent in the middle of the stream, as the idle flush of an asynchronous
        // application's termination attempts does, while grants for parked buffers may be unused
        if constexpr (requires { queue.flush_all_buffers(); }) {
            if (flush_every > 0 && ++posted % flush_every == 0) {
                queue.flush_all_buffers();
            }
        }
    }
    while (!queue.terminate(on_message)) {
    }

    outcome.parked_for_credit = q.num_parked_for_credit();
    outcome.redirect_buffer_stalls = q.num_redirect_buffer_stalls();
    outcome.overflow_capacity_waits = q.num_overflow_capacity_waits();
    outcome.drain_capacity_waits = q.num_drain_capacity_waits();
    outcome.grants_sent = q.num_grants_sent();
    outcome.credit_requests_sent = q.num_credit_requests_sent();
    outcome.credit_requests_deferred = q.num_credit_requests_deferred();
    outcome.pending_at_end = q.pending_elements();
    outcome.flow_control = q.flow_control_enabled();
    return outcome;
}

Outcome run_alltoall(kamping::Communicator<> const& comm, briefkasten::Config conf,
                     bool poll_while_posting = true, bool indirect = true, std::size_t flush_every = 0) {
    std::vector<int> data(NUM_LOCAL_ELEMENTS);
    std::default_random_engine generator{static_cast<std::default_random_engine::result_type>(comm.rank())};
    std::uniform_int_distribution<int> distribution(0, comm.size_signed() - 1);
    std::ranges::generate(data, [&]() { return distribution(generator); });

    auto flat = briefkasten::BufferedMessageQueueBuilder<int>(comm.mpi_communicator(), conf)
                    .with_merger(briefkasten::aggregation::EnvelopeSerializationMerger{})
                    .with_splitter(briefkasten::aggregation::EnvelopeSerializationSplitter<int>{})
                    .build();
    if (!indirect) {
        return exchange(comm, flat, flat, data, poll_while_posting, flush_every);
    }
    briefkasten::IndirectionAdapter queue{std::move(flat),
                                          briefkasten::GridIndirectionScheme{comm.mpi_communicator()}};
    return exchange(comm, queue, queue.queue(), data, poll_while_posting, flush_every);
}

std::size_t global_sum(kamping::Communicator<> const& comm, std::size_t value) {
    return comm.allreduce_single(kamping::params::send_buf(value), kamping::params::op(std::plus<>{}));
}
}  // namespace

/// Flow control is on by default under indirection, and the proxy must never block.
TEST(FlowControlTest, indirect_alltoall_delivers_everything) {
    kamping::Communicator<> comm;
    auto outcome = run_alltoall(comm, briefkasten::Config{});

    EXPECT_TRUE(outcome.flow_control);
    EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
    EXPECT_EQ(outcome.pending_at_end, 0U);
    // The whole point: with credits, nothing ever waits for send capacity. Both counters sit on blocking
    // loops, and the overflow one is on the redirection handler's path -- a proxy spinning there is a receive
    // slot left disarmed, which is the defect this exists to remove. They must be exactly zero, not small.
    EXPECT_EQ(outcome.overflow_capacity_waits, 0U);
    EXPECT_EQ(outcome.drain_capacity_waits, 0U);
    EXPECT_EQ(outcome.redirect_buffer_stalls, 0U);
}

/// The A/B control: an explicit budget of 0 turns credits off and restores the blocking behaviour. It must
/// still deliver everything, or the comparison the measurements rest on is not like-for-like.
TEST(FlowControlTest, indirect_alltoall_without_flow_control) {
    kamping::Communicator<> comm;
    briefkasten::Config conf;
    conf.num_credit_buffers = 0;
    auto outcome = run_alltoall(comm, conf);

    EXPECT_FALSE(outcome.flow_control);
    EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
    EXPECT_EQ(outcome.pending_at_end, 0U);
}

/// A window small enough that buffers are parked and have to wait for grants. A parked buffer is the state in
/// which termination would most likely fire early and lose data.
TEST(FlowControlTest, parking_under_a_tiny_window_still_delivers_everything) {
    kamping::Communicator<> comm;
    briefkasten::Config conf;
    conf.local_threshold_bytes = 1024;  // 256 elements per buffer
    conf.num_credit_buffers = 2;        // two buffers of credit per peer: as tight as the design allows
    // Deliberately no polling while posting. A sender that services its own inbox between posts keeps its
    // peers' windows fed and never starves -- which is what happened at 2 ranks, where the grid degenerates
    // to a single column and nothing is redirected. Withholding the poll is what forces buffers to be parked,
    // and it also exercises the intended backpressure: the sender ends up blocking on the buffer pool,
    // which is the one place it is still allowed to block.
    auto outcome = run_alltoall(comm, conf, /*poll_while_posting=*/false);

    EXPECT_TRUE(outcome.flow_control);
    EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
    EXPECT_EQ(outcome.pending_at_end, 0U);
    EXPECT_EQ(outcome.redirect_buffer_stalls, 0U);
    EXPECT_EQ(outcome.overflow_capacity_waits, 0U);
    // Grants are volume-driven, not timing-driven -- one falls due every time half a window is consumed --
    // so any run with a peer and this much traffic must have sent some. This is what proves the protocol
    // actually ran rather than sitting inert behind an over-generous window.
    if (comm.size() > 1) {
        EXPECT_GT(global_sum(comm, outcome.grants_sent), 0U);
    }
    // Parking, unlike granting, needs the sender to actually outrun its credit, and that cannot be forced
    // at 2 ranks: round(sqrt(2)) is 1, so the grid is a single column, nothing is redirected, and the
    // sender's own overflow poll refreshes its credit before it can run out. From 3 ranks up there is a
    // redirect hop and the round trip is long enough that buffers really are parked.
    if (comm.size() >= 3) {
        EXPECT_GT(global_sum(comm, outcome.parked_for_credit), 0U);
    }
}

/// Receiver budget, flat: no window up front, every buffer waits for a request and a grant, and a budget of one
/// buffer serves the requests one at a time. Without polling while posting, senders park until the pool is full.
TEST(FlowControlTest, receiver_budget_delivers_everything) {
    kamping::Communicator<> comm;
    for (std::size_t budget : {1, 4}) {
        for (bool poll_while_posting : {true, false}) {
            briefkasten::Config conf;
            conf.local_threshold_bytes = 1024;
            conf.receiver_credit_budget = budget;
            auto outcome = run_alltoall(comm, conf, poll_while_posting, /*indirect=*/false);

            EXPECT_TRUE(outcome.flow_control);
            EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
            EXPECT_EQ(outcome.pending_at_end, 0U);
            EXPECT_EQ(outcome.overflow_capacity_waits, 0U);
            EXPECT_EQ(outcome.drain_capacity_waits, 0U);
            // every grant answers a request
            EXPECT_GT(global_sum(comm, outcome.credit_requests_sent), 0U);
            EXPECT_LE(global_sum(comm, outcome.grants_sent), global_sum(comm, outcome.credit_requests_sent));
            // with p >= 3 several senders ask one receiver at once
            if (comm.size() >= 3 && budget == 1 && !poll_while_posting) {
                EXPECT_GT(global_sum(comm, outcome.credit_requests_deferred), 0U);
            }
        }
    }
}

/// IndirectionAdapter turns the receiver budget off: the grid already bounds the fan-in.
TEST(FlowControlTest, receiver_budget_is_off_under_indirection) {
    kamping::Communicator<> comm;
    briefkasten::Config conf;
    conf.receiver_credit_budget = 1;
    auto outcome = run_alltoall(comm, conf);

    EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
    EXPECT_EQ(global_sum(comm, outcome.credit_requests_sent), 0U);
}

/// Receiver budget with partially filled buffers flushed between posts. A grant that arrives while the send slots are
/// full must still go to the parked buffers it was asked for, not to a buffer flushed meanwhile.
TEST(FlowControlTest, receiver_budget_with_flushes_while_posting) {
    kamping::Communicator<> comm;
    for (std::size_t budget : {1, 8}) {
        for (std::size_t flush_every : {7, 100}) {
            briefkasten::Config conf;
            conf.local_threshold_bytes = 1024;
            conf.num_request_slots = 2;  // full send slots are what leaves a grant unused until the next poll
            conf.receiver_credit_budget = budget;
            auto outcome = run_alltoall(comm, conf, /*poll_while_posting=*/true, /*indirect=*/false, flush_every);

            EXPECT_EQ(global_sum(comm, outcome.received), NUM_LOCAL_ELEMENTS * comm.size());
            EXPECT_EQ(outcome.pending_at_end, 0U);
        }
    }
}

namespace {
/// An asynchronous application: every message received with a hop count left is sent on to a random rank, and a rank
/// attempts termination only when it has nothing left to send. Messages that arrive during an attempt abort it, so
/// the next attempt's idle flush runs right after an aborted send wait.
std::size_t run_hops(kamping::Communicator<> const& comm, briefkasten::Config conf, std::size_t num_initial,
                     int num_hops) {
    auto queue = briefkasten::BufferedMessageQueueBuilder<int>(comm.mpi_communicator(), conf)
                     .with_merger(briefkasten::aggregation::EnvelopeSerializationMerger{})
                     .with_splitter(briefkasten::aggregation::EnvelopeSerializationSplitter<int>{})
                     .build();
    std::default_random_engine generator{static_cast<std::default_random_engine::result_type>(comm.rank() + 17)};
    std::uniform_int_distribution<int> destination(0, comm.size_signed() - 1);
    std::vector<int> outbox(num_initial, num_hops);
    std::size_t received = 0;
    auto on_message = [&](auto envelope) {
        for (int hops_left : envelope.message) {
            received++;
            if (hops_left > 0) {
                outbox.push_back(hops_left - 1);
            }
        }
    };
    std::vector<int> sending;
    while (true) {
        while (!outbox.empty()) {
            sending.clear();
            std::swap(sending, outbox);
            for (int hops_left : sending) {
                queue.post_message_blocking(hops_left, destination(generator), on_message);
            }
        }
        if (queue.terminate(on_message) && outbox.empty()) {
            break;
        }
    }
    return received;
}
}  // namespace

/// Receiver budget under the asynchronous pattern, with few send slots so that grants arrive while they are full.
TEST(FlowControlTest, receiver_budget_asynchronous_hops) {
    kamping::Communicator<> comm;
    constexpr std::size_t num_initial = 20'000;
    constexpr int num_hops = 4;
    for (std::size_t budget : {0, 1, 8}) {
        briefkasten::Config conf;
        conf.local_threshold_bytes = 1024;
        conf.num_request_slots = 2;
        conf.receiver_credit_budget = budget;
        auto received = run_hops(comm, conf, num_initial, num_hops);
        EXPECT_EQ(global_sum(comm, received), num_initial * (num_hops + 1) * comm.size());
    }
}
