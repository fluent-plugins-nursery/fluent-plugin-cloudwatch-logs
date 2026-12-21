---
name: Issue
about: Report a problem or ask for a feature
labels: waiting-for-triage
---

#### Problem

...

#### Steps to replicate

Provide example config and message

#### Expected Behavior or What you need to ask

...

#### Using Fluentd and CloudWatchLogs plugin versions

* OS version
* Bare Metal or within Docker or Kubernetes or others?
* Fluentd v0.12 or v0.14/v1.0
  * paste result of ``fluentd --version`` or ``td-agent --version``
* Dependent gem versions
  * paste boot log of fluentd or td-agent
  * paste result of ``fluent-gem list``, ``td-agent-gem list`` or your Gemfile.lock
