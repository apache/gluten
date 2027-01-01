/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "shuffle/ReaderThreadPool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <thread>
#include <vector>

namespace gluten {

namespace {

// Runs `body` on a detached thread and returns whether it finished within `timeout`. A hung body
// stays blocked in its thread, so the test can fail instead of blocking the whole test binary.
bool finishesWithin(std::function<void()> body, std::chrono::seconds timeout) {
  auto done = std::make_shared<std::promise<void>>();
  auto future = done->get_future();
  std::thread([body = std::move(body), done]() {
    body();
    done->set_value();
  }).detach();
  return future.wait_for(timeout) == std::future_status::ready;
}

} // namespace

// Regression test: shutdown() used to set the stop flag and notify the workers without holding the
// queue mutex. A worker that had just found the queue empty and was about to wait missed the
// notification and waited forever, so shutdown() hung in join(). Shutting down right after creation,
// while the workers are entering their first wait, hits that window.
TEST(ReaderThreadPoolTest, shutdownRightAfterCreationDoesNotHang) {
  constexpr int kIterations = 5000;
  const bool finished = finishesWithin(
      []() {
        for (int i = 0; i < kIterations; ++i) {
          ReaderThreadPool pool(8);
          pool.shutdown();
        }
      },
      std::chrono::seconds(120));
  ASSERT_TRUE(finished) << "ReaderThreadPool::shutdown() did not return";
}

// A shutdown() call that runs while another one is still waiting for a running task must not return
// before that task has finished and the workers have exited.
TEST(ReaderThreadPoolTest, concurrentShutdownWaitsForRunningTask) {
  ReaderThreadPool pool(2);
  std::promise<void> taskStarted;
  std::promise<void> releaseTask;
  std::shared_future<void> released = releaseTask.get_future().share();
  std::atomic<bool> taskFinished{false};
  std::vector<ReaderThreadPool::Task> tasks;
  tasks.emplace_back([&taskStarted, released, &taskFinished]() {
    taskStarted.set_value();
    released.wait();
    taskFinished.store(true);
  });
  pool.submitBatch(std::move(tasks), 0);
  pool.start();
  taskStarted.get_future().wait();

  // The first call sets the stop flag, then waits in join() for the blocked task.
  std::thread first([&pool]() { pool.shutdown(); });
  while (!pool.isShutdown()) {
    std::this_thread::yield();
  }

  auto second = std::async(std::launch::async, [&pool, &taskFinished]() {
    pool.shutdown();
    return taskFinished.load();
  });
  EXPECT_EQ(second.wait_for(std::chrono::milliseconds(200)), std::future_status::timeout)
      << "A second shutdown() call returned while a task was still running";

  releaseTask.set_value();
  EXPECT_TRUE(second.get());
  first.join();
}

} // namespace gluten
