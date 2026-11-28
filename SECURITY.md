# Security

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/asdkabachok/distributed-memory-fabric-public/security/advisories/new) if it is enabled. Otherwise, contact a repository maintainer privately. Include the affected commit or version, the deployment topology, the observed impact, and a minimal description. Redact private keys, authorization URLs, complete memory pages, and any data that could identify another person's system. Keep the report private while the maintainers investigate.

## Deployment boundary

- Use a dedicated cluster CA and install a unique certificate and private key on each node. Possession of a valid client certificate authorizes requests to provision RAM, so use the firewall to restrict TCP 7443 to the intended interfaces. Use WireGuard between networks.
- Protect the host, key directory, Unix sockets or named pipe, and the shadow file. The shadow can contain live process data and should reside on storage encrypted at rest when that is required by the data.
- Validate any swap workload in an isolated Linux VM first. The local disk, the DMF process, and Linux reclaim making forward progress remain prerequisites for live swap.
- The dashboard is served locally. Keep the URL containing its random path private.
