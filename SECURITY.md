# Security

## Reporting

Use **Security → Report a vulnerability** on the GitHub repository when it is offered. Otherwise open an issue that only asks for a private contact, with no details in it. In the private report, include the version (`VERSION`), what an attacker needs, and the steps.

## Supported versions

Only the latest commit on `main` is supported.

## Scope

In scope: access to the API without the owner key, secrets reaching the model, logs or clients, an action that runs without the approval it needs, escape from the workspace or browser sandbox, and requests to private network addresses caused by remote content.

Out of scope: an attacker who already controls the host or the owner's account, the owner's own choice of model provider or integrations, and servers exposed without the documented HTTPS setup.

The rules the code must keep are in [docs/06-security-invariants.md](docs/06-security-invariants.md).
