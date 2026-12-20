# Security

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through
GitHub's "Report a vulnerability" form in this repository's Security tab.

## Supported versions

Only the latest v0.1.x release receives fixes.

## Out of scope

A shared Host is not a security boundary between Pods. Pods of `runv8-shared` may share a
Host, and Pods that share a Host fail together when one of them uses up the Host's memory
(see [Sharing a Host](README.md#sharing-a-host-what-to-expect)). `group_by: image` groups
apps of different Pods and is only for users who trust one another. A report that one Pod
on a shared Host can bring down, slow down or exhaust the Pods beside it is expected
behaviour, not a vulnerability. Use `runv8-dedicated` for code you do not trust to share a
Host.

There is no promised response time.
