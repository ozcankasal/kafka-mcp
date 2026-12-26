# Security

## Report a problem

Please do not open a public issue for it. Use [**Report a vulnerability**](https://github.com/ozcankasal/kafka-mcp/security/advisories/new) on the Security tab of this repository. If you do not see it, open an issue that only asks for a private contact.

Say what you did, what happened, and which version you used. One person maintains this project, so an answer can take a few days. When the problem is fixed, the release notes name you, unless you prefer otherwise.

## Versions

Only the newest version gets fixes for now.

## What counts

Anything that lets somebody do or see more than their roles allow. For example:

- a change without the approval it needs, or with an approval that was given for something else
- personal data that a protection rule should have masked
- an agent that gets further than the person who answers for it
- a change to the audit log that its check does not notice, by somebody without the installation secret
- a request that makes the gateway connect to an address that is not in its configuration

[The security model](docs/security-model.md) says what the gateway protects from, and what it does not. A known limit from that page is not a vulnerability, but better ideas are welcome.
