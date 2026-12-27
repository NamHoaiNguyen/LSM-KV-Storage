#ifndef COMMON_THREAD_POOL_H
#define COMMON_THREAD_POOL_H

#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

constexpr unsigned int kDefaultNumThreadsInThreadPool = 8;

} // namespace

namespace kvs {

class ThreadPool {
public:
  inline explicit ThreadPool(int num_threads);

  // Call Shutdown()
  inline ~ThreadPool();

  // No copy allowed
  ThreadPool(const ThreadPool &) = delete;
  ThreadPool &operator=(const ThreadPool &) = delete;

  // No move allowed
  ThreadPool(ThreadPool &&) = delete;
  ThreadPool &operator=(ThreadPool &&) = delete;

  // Add a job to the queue.
  // Throw std::runtime_error if thread pool has finished its shutdown (there
  // is no job left and nobody will ever execute a new one).
  // NOTE: While shutdown is in progress, a job that is running is still
  // allowed to enqueue other jobs (for example a flush job that spreads its
  // work to other threads, or a job that schedules a cleanup). Those jobs are
  // executed before shutdown finishes.
  template <typename Functor, typename... Args>
  inline decltype(auto) Enqueue(Functor &&functor, Args &&...args) const;

  // Wait until ALL jobs are finished, including jobs that are in the queue and
  // jobs that are enqueued by running jobs, then stop all worker threads.
  // When this method returns, no worker thread is alive anymore. So objects
  // used by jobs can be destroyed safely after that.
  // It is safe to call this method many times. It MUST NOT be called from a
  // job that is executed by this thread pool.
  inline void Shutdown();

private:
  inline void ExecuteJobs() const;

  mutable std::condition_variable cv_;

  // Protect jobs_, num_running_jobs_ and shutdown_
  mutable std::mutex mutex_;

  unsigned int num_threads_;

  mutable bool shutdown_;

  // Number of jobs that are being executed by workers
  mutable unsigned int num_running_jobs_;

  mutable std::queue<std::function<void()>> jobs_;

  std::vector<std::thread> workers_;

  // Serialize callers of Shutdown()
  std::mutex shutdown_mutex_;
};

ThreadPool::ThreadPool(int num_threads)
    : num_threads_(num_threads), shutdown_(false), num_running_jobs_(0) {
  for (unsigned int i = 0; i < num_threads_; i++) {
    workers_.emplace_back([this]() { ExecuteJobs(); });
  }
}

ThreadPool::~ThreadPool() { Shutdown(); }

void ThreadPool::ExecuteJobs() const {
  std::unique_lock lock(mutex_);

  while (true) {
    // A worker can only stop when shutdown is requested AND there is nothing
    // left to do. A job that is still running can enqueue other jobs, so an
    // idle worker must stay alive until all running jobs are finished.
    cv_.wait(lock, [this]() {
      return !this->jobs_.empty() ||
             (this->shutdown_ && this->num_running_jobs_ == 0);
    });

    if (jobs_.empty()) {
      // Shutdown is requested, queue is empty and no job is running. So no new
      // job can show up anymore.
      return;
    }

    std::function<void()> job = std::move(jobs_.front());
    jobs_.pop();
    num_running_jobs_++;

    lock.unlock();
    job();
    // Release resources owned by job before taking the lock again
    job = nullptr;
    lock.lock();

    num_running_jobs_--;
    if (shutdown_ && jobs_.empty() && num_running_jobs_ == 0) {
      // Last job has just finished. Wake up idle workers to let them stop
      cv_.notify_all();
    }
  }
}

void ThreadPool::Shutdown() {
  std::scoped_lock shutdown_lock(shutdown_mutex_);

  {
    // shutdown_ MUST be changed while holding mutex_. Otherwise a worker that
    // has just checked it, but hasn't started waiting yet, would miss the
    // notification below and sleep forever.
    std::scoped_lock lock(mutex_);
    shutdown_ = true;
  }
  cv_.notify_all();

  for (auto &worker : workers_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

template <typename Functor, typename... Args>
decltype(auto) ThreadPool::Enqueue(Functor &&functor, Args &&...args) const {
  using ReturnType = std::invoke_result_t<Functor, Args...>;
  auto task = std::make_shared<std::packaged_task<ReturnType()>>(
      std::bind(std::forward<Functor>(functor), std::forward<Args>(args)...));
  std::future<ReturnType> result = task->get_future();
  std::function<void()> job = [task]() { return (*task)(); };

  {
    std::scoped_lock lock(mutex_);
    if (shutdown_ && jobs_.empty() && num_running_jobs_ == 0) {
      // All workers have stopped (or are stopping), nobody would execute this
      // job.
      throw std::runtime_error(
          "Couldn't ask new task because threadpool was shut down");
    }

    jobs_.emplace(std::move(job));
  }

  cv_.notify_one();
  return result;
}

} // namespace kvs

#endif // COMMON_THREAD_POOL_H
