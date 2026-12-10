<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# AGENTS.md

## Security

See the [Apache StormCrawler Security Model](https://stormcrawler.apache.org/security/) for the project's
threat model, trust boundaries, in-scope / out-of-scope declarations, and known non-findings before
reporting security issues. See also [SECURITY.md](SECURITY.md).

## Policy

StormCrawler follows the
[ASF generative tooling guidance](https://www.apache.org/legal/generative-tooling.html).
In short:

- AI tools may help write code. The contributor reviews every line, can
  explain it, and is responsible for it, including that the tool's terms allow
  the output to be contributed under the Apache License.
- Never include third-party code or data without a compatible license.
- Disclose AI help in the commit message. The ASF recommends naming the tool;
  StormCrawler requires this form of it: a `Generated-by:` trailer naming the tool
  and its version and the model and its version, for example
  `Generated-by: ExampleCoder 2.1.0 (example-model 4.5)`.
  Do not use `Co-authored-by:` for AI tools: a tool is not an author.
  The human is the author and signs off the commit (`git commit -s`).
- An agent may edit, build and commit locally. It should not push, open pull
  requests, file issues, post comments or reply to reviewers on its own, only
  with the explicit approval of the person using it.
- What is posted is that person's own words. AI-generated text is quoted and
  marked as such.
- When in doubt, ask on GitHub Discussions or dev@stormcrawler.apache.org.

## Formatting and style checks

ALWAYS run both of these before committing, in this order:

```
mvn git-code-format:format-code -Dgcf.globPattern="**/*" -Dskip.format.code=false
mvn checkstyle:check
```

The first rewrites the files to the project's Java formatting. The second checks them against
`checkstyle.xml` and fails on violations the formatter does not fix, such as star imports.
Fix anything it reports before committing.

The commit hook skips formatting, so unformatted code is not caught at commit time.
