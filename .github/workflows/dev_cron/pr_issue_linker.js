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

function detectIssueID(title) {
  if (!title) {
    return null;
  }
  const matched = /^\[GLUTEN-\d+\]/.exec(title);
  if (!matched) {
    return null;
  }
  // Currently only consider one GitHub issue is referenced.
  const issueID = matched[0].replace(/[^0-9]/ig, "");
  return issueID;
}

/**
 * @param {string | undefined} text newline-separated pull request numbers
 * @returns {number[]}
 */
function parsePullRequestNumbers(text) {
  const lines = (text || "").split("\n").map((line) => line.trim()).filter((line) => line !== "");
  const invalid = lines.filter((line) => !/^[1-9][0-9]*$/.test(line));
  if (invalid.length > 0) {
    throw new Error(`Not a pull request number: ${invalid.map((line) => JSON.stringify(line)).join(", ")}`);
  }
  return lines.map(Number);
}

async function appendToPRDescription(github, context, pullRequestNumber) {
  const { data: pullRequest } = await github.rest.pulls.get({
    owner: context.repo.owner,
    repo: context.repo.repo,
    pull_number: pullRequestNumber
  });

  const issuesID = detectIssueID(pullRequest.title);
  if (!issuesID) {
    return;
  }

  const issueReference = `#${issuesID}`;
  const currentBody = pullRequest.body || "";

  // Check if the issues URL or reference is already in the PR description.
  // `(?![0-9])` keeps #123 from matching #1234.
  const linked = new RegExp(`(github\\.com/apache/gluten/issues/|#)${issuesID}(?![0-9])`, "i");
  if (linked.test(currentBody)) {
    return;
  }

  // Append the issues URL to the PR description.
  const updatedBody = `${currentBody}\n\nRelated issue: ${issueReference}`;

  // Update the PR description.
  await github.rest.pulls.update({
    owner: context.repo.owner,
    repo: context.repo.repo,
    pull_number: pullRequestNumber,
    body: updatedBody
  });
}

// A retry cannot fix these, for example 422 when the body would exceed the size limit.
// Failing the step on them would fail every run until the PR leaves the window.
const PERMANENT_STATUSES = new Set([400, 404, 410, 422]);

// prNumbers: newline-separated pull request numbers. A failure on one PR does not
// stop the others; the step fails at the end, listing the PRs that failed.
module.exports = async ({ github, context, core, prNumbers }) => {
  let numbers;
  try {
    numbers = parsePullRequestNumbers(prNumbers);
  } catch (error) {
    core.setFailed(error.message);
    return;
  }

  const failed = [];
  for (const pullRequestNumber of numbers) {
    try {
      await appendToPRDescription(github, context, pullRequestNumber);
    } catch (error) {
      if (PERMANENT_STATUSES.has(error.status)) {
        core.warning(`#${pullRequestNumber}: skipped, ${error.message}`);
      } else {
        core.error(`#${pullRequestNumber}: ${error.message}`);
        failed.push(`#${pullRequestNumber}`);
      }
    }
  }
  if (failed.length > 0) {
    core.setFailed(`Could not link referenced issues for ${failed.join(", ")}`);
  }
};
