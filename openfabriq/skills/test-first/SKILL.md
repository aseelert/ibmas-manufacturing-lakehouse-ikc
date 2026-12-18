---
name: test-first
description: How to change code test first where the project has tests, and show the proof in the pull request.
---

# Test first

Where the project has a test suite, no code without a test that failed first.

1. **Red.** One small test for one behaviour, named after what should happen.
2. **Watch it fail** for the expected reason. Keep the end of the output.
3. **Green.** The smallest change that makes it pass.
4. **The whole suite** and the factory's commands. A failing test you did not break is named in the pull request.

A bug's first test reproduces the bug and stays as the regression test. Where there is nothing to test (docs, configuration, code the factory cannot run), say so per criterion instead of writing a test that checks nothing.
