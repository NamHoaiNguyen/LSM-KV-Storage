#include <gtest/gtest.h>

#include "common/thread_pool.h"

// libC++
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <latch>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace kvs {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

// Run a function on another thread and fail (instead of hanging the whole
// test suite forever) if it doesn't finish in time
template <typename Functor> bool FinishesInTime(Functor &&functor) {
  std::packaged_task<void()> task(std::forward<Functor>(functor));
  std::future<void> done = task.get_future();
  std::thread runner(std::move(task));

  const bool finished =
      done.wait_for(kWaitTimeout) == std::future_status::ready;
  if (finished) {
    runner.join();
  } else {
    // Can't do anything else with a thread that is stuck
    runner.detach();
  }

  return finished;
}

} // namespace

TEST(ThreadPoolTest, EnqueueReturnsResultOfJob) {
  ThreadPool thread_pool(4);

  std::vector<std::future<int>> results;
  for (int i = 0; i < 100; i++) {
    results.push_back(
        thread_pool.Enqueue([](int value) { return value * 2; }, i));
  }
  std::future<std::string> text =
      thread_pool.Enqueue([]() { return std::string("done"); });

  for (int i = 0; i < 100; i++) {
    EXPECT_EQ(results[i].get(), i * 2);
  }
  EXPECT_EQ(text.get(), "done");
}

TEST(ThreadPoolTest, ExceptionOfJobIsKeptInFuture) {
  ThreadPool thread_pool(2);

  std::future<void> failed = thread_pool.Enqueue(
      []() { throw std::runtime_error("job failed"); });
  EXPECT_THROW(failed.get(), std::runtime_error);

  // Workers are still alive after a job threw an exception
  EXPECT_EQ(thread_pool.Enqueue([]() { return 7; }).get(), 7);
}

// All jobs that are in the queue must be executed before thread pool is
// destroyed
TEST(ThreadPoolTest, DestructorExecutesAllQueuedJobs) {
  const int num_jobs = 500;
  std::atomic<int> executed{0};

  {
    ThreadPool thread_pool(2);
    for (int i = 0; i < num_jobs; i++) {
      thread_pool.Enqueue([&executed]() {
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        executed.fetch_add(1);
      });
    }
  }

  EXPECT_EQ(executed.load(), num_jobs);
}

TEST(ThreadPoolTest, ShutdownExecutesAllQueuedJobs) {
  const int num_jobs = 500;
  std::atomic<int> executed{0};

  ThreadPool thread_pool(3);
  for (int i = 0; i < num_jobs; i++) {
    thread_pool.Enqueue([&executed]() {
      std::this_thread::sleep_for(std::chrono::microseconds(200));
      executed.fetch_add(1);
    });
  }

  ASSERT_TRUE(FinishesInTime([&thread_pool]() { thread_pool.Shutdown(); }));
  // No job is running or waiting after Shutdown() returned
  EXPECT_EQ(executed.load(), num_jobs);
}

TEST(ThreadPoolTest, ShutdownCanBeCalledManyTimes) {
  std::atomic<int> executed{0};

  {
    ThreadPool thread_pool(4);
    thread_pool.Enqueue([&executed]() { executed.fetch_add(1); });

    thread_pool.Shutdown();
    thread_pool.Shutdown();
    thread_pool.Shutdown();
    // Destructor calls Shutdown() one more time
  }

  EXPECT_EQ(executed.load(), 1);
}

TEST(ThreadPoolTest, EnqueueAfterShutdownThrows) {
  ThreadPool thread_pool(2);
  std::atomic<int> executed{0};

  thread_pool.Enqueue([&executed]() { executed.fetch_add(1); }).get();
  thread_pool.Shutdown();

  EXPECT_THROW(thread_pool.Enqueue([&executed]() { executed.fetch_add(1); }),
               std::runtime_error);
  EXPECT_EQ(executed.load(), 1);
}

// Regression test: flag "shutdown" used to be changed without holding the
// mutex, so a worker that was about to sleep could miss the notification and
// the destructor waited for it forever.
TEST(ThreadPoolTest, CreateAndDestroyRepeatedly) {
  ASSERT_TRUE(FinishesInTime([]() {
    for (int i = 0; i < 500; i++) {
      ThreadPool thread_pool(4);
      if (i % 2 == 0) {
        thread_pool.Enqueue([]() {});
      }
    }
  }));
}

// Regression test: a job that was still running when shutdown started wasn't
// able to enqueue other jobs (Enqueue() threw), so the work it was in charge
// of was dropped silently.
TEST(ThreadPoolTest, RunningJobCanEnqueueJobsDuringShutdown) {
  const int chain_length = 20;
  std::atomic<int> executed{0};
  std::atomic<int> rejected{0};
  std::promise<void> first_job_started;
  std::atomic<bool> shutdown_requested{false};

  ThreadPool thread_pool(4);

  // Each job enqueues the next one, like a job that re-schedules itself
  std::function<void(int)> job = [&](int remaining) {
    if (remaining == chain_length) {
      first_job_started.set_value();
      // Wait until Shutdown() is being called
      while (!shutdown_requested.load()) {
        std::this_thread::yield();
      }
    }
    // Give Shutdown() time to mark thread pool as shutting down
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    executed.fetch_add(1);
    if (remaining > 1) {
      try {
        thread_pool.Enqueue(job, remaining - 1);
      } catch (const std::runtime_error &) {
        rejected.fetch_add(1);
      }
    }
  };

  thread_pool.Enqueue(job, chain_length);
  first_job_started.get_future().wait();

  ASSERT_TRUE(FinishesInTime([&]() {
    shutdown_requested.store(true);
    thread_pool.Shutdown();
  }));

  EXPECT_EQ(rejected.load(), 0);
  EXPECT_EQ(executed.load(), chain_length);
}

// Same shape as the job that flushes memtables: a job spreads its work to
// other threads of the same thread pool and waits for them. Thread pool must
// keep enough workers alive to execute those sub jobs while it is shutting
// down, otherwise the parent job waits forever.
TEST(ThreadPoolTest, RunningJobCanWaitForItsSubJobsDuringShutdown) {
  const int num_parent_jobs = 3;
  const int num_sub_jobs = 8;
  std::atomic<int> sub_jobs_executed{0};
  std::atomic<int> parents_finished{0};
  std::atomic<int> rejected{0};
  std::latch parents_started(num_parent_jobs);
  std::atomic<bool> shutdown_requested{false};

  ThreadPool thread_pool(4);

  for (int parent = 0; parent < num_parent_jobs; parent++) {
    thread_pool.Enqueue([&]() {
      parents_started.count_down();
      while (!shutdown_requested.load()) {
        std::this_thread::yield();
      }
      // Give Shutdown() time to mark thread pool as shutting down and idle
      // worker time to notice it
      std::this_thread::sleep_for(std::chrono::milliseconds(20));

      std::latch all_done(num_sub_jobs);
      for (int i = 0; i < num_sub_jobs; i++) {
        try {
          thread_pool.Enqueue([&sub_jobs_executed, &all_done]() {
            sub_jobs_executed.fetch_add(1);
            all_done.count_down();
          });
        } catch (const std::runtime_error &) {
          rejected.fetch_add(1);
          all_done.count_down();
        }
      }
      all_done.wait();
      parents_finished.fetch_add(1);
    });
  }
  parents_started.wait();

  ASSERT_TRUE(FinishesInTime([&]() {
    shutdown_requested.store(true);
    thread_pool.Shutdown();
  }));

  EXPECT_EQ(rejected.load(), 0);
  EXPECT_EQ(parents_finished.load(), num_parent_jobs);
  EXPECT_EQ(sub_jobs_executed.load(), num_parent_jobs * num_sub_jobs);
}

// A long-running job (like background threads of caches) occupies a worker
// until it is told to stop. Shutdown() must wait for it.
TEST(ThreadPoolTest, ShutdownWaitsForLongRunningJob) {
  std::mutex mutex;
  std::condition_variable cv;
  bool stop = false;
  std::atomic<bool> long_job_finished{false};
  std::promise<void> long_job_started;

  ThreadPool thread_pool(2);
  thread_pool.Enqueue([&]() {
    long_job_started.set_value();
    std::unique_lock lock(mutex);
    cv.wait(lock, [&stop]() { return stop; });
    long_job_finished.store(true);
  });
  long_job_started.get_future().wait();

  std::atomic<bool> shutdown_returned{false};
  std::thread closer([&]() {
    thread_pool.Shutdown();
    shutdown_returned.store(true);
  });

  // Shutdown() can't return while the job is still running
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(shutdown_returned.load());
  EXPECT_FALSE(long_job_finished.load());

  {
    std::scoped_lock lock(mutex);
    stop = true;
  }
  cv.notify_all();
  closer.join();

  EXPECT_TRUE(shutdown_returned.load());
  EXPECT_TRUE(long_job_finished.load());
}

TEST(ThreadPoolTest, ConcurrentEnqueueFromManyThreads) {
  const int num_producers = 8;
  const int num_jobs_each_producer = 2000;
  std::atomic<int> executed{0};

  {
    ThreadPool thread_pool(4);

    std::vector<std::thread> producers;
    for (int i = 0; i < num_producers; i++) {
      producers.emplace_back([&]() {
        for (int j = 0; j < num_jobs_each_producer; j++) {
          thread_pool.Enqueue([&executed]() { executed.fetch_add(1); });
        }
      });
    }
    for (auto &producer : producers) {
      producer.join();
    }
  }

  EXPECT_EQ(executed.load(), num_producers * num_jobs_each_producer);
}

} // namespace kvs
