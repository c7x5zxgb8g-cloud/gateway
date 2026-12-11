# Deployment Egress Isolation Guide (500+ Account Scale)

When operating large pools of OAuth / Antigravity / Gemini accounts on a shared gateway host, **defense-in-depth egress isolation** prevents any accidental direct connection from leaking the gateway server's real IP address to upstream providers.

This guide pairs Sub2API's application-layer fail-closed proxy enforcement with physical network-layer egress controls.

---

## 1. Application-Layer Configuration (`config.yaml`)

Sub2API enforces fail-closed egress at the `HTTPUpstream` transport boundary whenever a request is tagged with `service.WithStrictProxyRequired(ctx)`:

- Requests for strict platforms with an empty `proxyURL` immediately fail closed with `service.ErrDirectEgressBlocked` and never fall back to direct egress.
- Connection pool isolation is forced to `account_proxy` regardless of the global default, and TLS-fingerprinted pools are keyed by `Profile.FingerprintDigest()` so distinct accounts and TLS profiles never share sockets.

Recommended `gateway` settings for 500+ accounts:

```yaml
gateway:
  # Platforms that MUST egress through an assigned proxy (fail-closed on empty proxy URL)
  strict_proxy_platforms:
    - antigravity
    - gemini

  # Per-account + per-proxy connection pool isolation
  connection_pool_isolation: account_proxy

  # Size client cache above active account count (>= 1024 for 500+ accounts; default 5000)
  max_upstream_clients: 5000
  client_idle_ttl_seconds: 900

  # Keep idle connections bounded per host to prevent FD exhaustion across 500+ pools
  max_idle_conns: 2560
  max_idle_conns_per_host: 4
  idle_conn_timeout_seconds: 90
```

Environment variable override:

```bash
GATEWAY_STRICT_PROXY_PLATFORMS=antigravity,gemini
GATEWAY_CONNECTION_POOL_ISOLATION=account_proxy
GATEWAY_MAX_UPSTREAM_CLIENTS=5000
GATEWAY_MAX_IDLE_CONNS_PER_HOST=4
GATEWAY_IDLE_CONN_TIMEOUT_SECONDS=90
```

---

## 2. Kubernetes `NetworkPolicy` (Recommended for Cluster Deployments)

The following `NetworkPolicy` applies a **default-deny egress** posture to Sub2API pods, permitting outbound traffic **only** to:

1. Cluster DNS (`UDP/TCP 53`)
2. PostgreSQL (`TCP 5432`)
3. Redis (`TCP 6379`)
4. Explicitly allowlisted proxy pool CIDRs and ports

All direct outbound `TCP/443` traffic to the public internet (including `*.googleapis.com`) is physically blocked by the CNI.

> **Prerequisite:** Use a CNI that enforces `NetworkPolicy` (e.g., Cilium, Calico, Antrea, or AWS VPC CNI with network policy enabled).

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: sub2api-egress-isolation
  namespace: sub2api
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: sub2api
  policyTypes:
    - Egress
  egress:
    # 1. Allow cluster DNS resolution (CoreDNS / kube-dns)
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
          podSelector:
            matchLabels:
              k8s-app: kube-dns
      ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53

    # 2. Allow PostgreSQL (replace podSelector or ipBlock with your DB target)
    - to:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: postgresql
      ports:
        - protocol: TCP
          port: 5432

    # 3. Allow Redis (replace podSelector or ipBlock with your Redis target)
    - to:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: redis
      ports:
        - protocol: TCP
          port: 6379

    # 4. Allow ONLY approved upstream egress proxy pools
    # Replace CIDRs and ports with your residential/ISP/static proxy gateways
    - to:
        - ipBlock:
            cidr: 203.0.113.0/24
        - ipBlock:
            cidr: 198.51.100.0/24
      ports:
        - protocol: TCP
          port: 8080   # HTTP CONNECT proxy
        - protocol: TCP
          port: 8443   # HTTPS CONNECT proxy
        - protocol: TCP
          port: 1080   # SOCKS5 proxy
        - protocol: TCP
          port: 443    # HTTPS proxy on 443 (restricted to proxy CIDRs only)
```

> **Note:** If PostgreSQL or Redis runs on managed external services (RDS, Cloud SQL, ElastiCache), replace the `podSelector` blocks with explicit `ipBlock.cidr` rules for those private subnets/endpoints.

---

## 3. Single-Host Linux / Docker `iptables` Rules

For bare-metal, VM, or single-host Docker Compose deployments, enforce owner-based or container-subnet egress rules so the `sub2api` process cannot open direct `443` sockets to the internet.

### 3.1 Dedicated Linux User (`sub2api`) via `OUTPUT` Chain

Run the `sub2api` binary under a dedicated UID (`sub2api`) and allowlist only your proxy pool CIDRs before rejecting all other `TCP/443` egress:

```bash
#!/usr/bin/env bash
set -euo pipefail

SUB2API_USER="sub2api"
PROXY_CIDRS=(
  "203.0.113.0/24"
  "198.51.100.0/24"
)

# Flush or create a dedicated chain for idempotent reloads
iptables -N SUB2API_EGRESS 2>/dev/null || iptables -F SUB2API_EGRESS

# 1. Allow established/related traffic and loopback
iptables -A SUB2API_EGRESS -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
iptables -A SUB2API_EGRESS -o lo -j ACCEPT

# 2. Allow private infrastructure (PostgreSQL, Redis, DNS)
iptables -A SUB2API_EGRESS -p udp --dport 53 -j ACCEPT
iptables -A SUB2API_EGRESS -p tcp --dport 53 -j ACCEPT
iptables -A SUB2API_EGRESS -d 127.0.0.1/32 -p tcp -m multiport --dports 5432,6379 -j ACCEPT
iptables -A SUB2API_EGRESS -d 10.0.0.0/8 -p tcp -m multiport --dports 5432,6379 -j ACCEPT

# 3. Allow explicitly approved proxy pool CIDRs (including proxy port 443/8080/8443/1080)
for cidr in "${PROXY_CIDRS[@]}"; do
  iptables -A SUB2API_EGRESS -d "${cidr}" -p tcp -j ACCEPT
done

# 4. Block ALL direct internet HTTPS egress from the sub2api UID
iptables -A SUB2API_EGRESS -p tcp --dport 443 -j REJECT --reject-with tcp-reset
iptables -A SUB2API_EGRESS -p udp --dport 443 -j REJECT --reject-with icmp-port-unreachable

# Attach chain to OUTPUT for the sub2api owner UID
iptables -C OUTPUT -m owner --uid-owner "${SUB2API_USER}" -j SUB2API_EGRESS 2>/dev/null || \
  iptables -I OUTPUT 1 -m owner --uid-owner "${SUB2API_USER}" -j SUB2API_EGRESS
```

Minimal standalone one-liner (after proxy CIDR `ACCEPT` rules are inserted above it):

```bash
iptables -A OUTPUT -m owner --uid-owner sub2api -p tcp --dport 443 -j REJECT
```

If IPv6 is enabled on the host, mirror the reject rule in `ip6tables` so dual-stack connections cannot bypass IPv4 rules:

```bash
ip6tables -A OUTPUT -m owner --uid-owner sub2api -p tcp --dport 443 -j REJECT
ip6tables -A OUTPUT -m owner --uid-owner sub2api -p udp --dport 443 -j REJECT
```

### 3.2 Docker Compose (`DOCKER-USER` Chain)

When running Sub2API in a container on a dedicated bridge subnet (e.g. `172.28.0.0/24`), apply the rules in the `DOCKER-USER` chain (which Docker preserves across restarts):

```bash
SUB2API_SUBNET="172.28.0.0/24"
PROXY_CIDR="203.0.113.0/24"

# Allow established return traffic and internal bridge communication
iptables -I DOCKER-USER 1 -s "${SUB2API_SUBNET}" -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN
iptables -I DOCKER-USER 2 -s "${SUB2API_SUBNET}" -d "${SUB2API_SUBNET}" -j RETURN

# Allow approved proxy pool CIDR
iptables -I DOCKER-USER 3 -s "${SUB2API_SUBNET}" -d "${PROXY_CIDR}" -j RETURN

# Reject direct internet TCP/443 from the sub2api container subnet
iptables -I DOCKER-USER 4 -s "${SUB2API_SUBNET}" -p tcp --dport 443 -j REJECT --reject-with tcp-reset
```

Persist rules across reboots with `iptables-persistent` / `netfilter-persistent save` (Debian/Ubuntu) or `iptables-save > /etc/sysconfig/iptables` (RHEL/Rocky).

---

## 4. Verification Checklist

1. **Direct egress must fail immediately** (TCP reset / connection refused):
   ```bash
   # As sub2api user (or inside the sub2api pod/container):
   sudo -u sub2api curl -sv --max-time 5 https://oauth2.googleapis.com/
   # Expected: Immediate connection refused / reset
   ```
2. **Proxy egress must succeed**:
   ```bash
   sudo -u sub2api curl -sv --max-time 10 -x "https://user:pass@203.0.113.10:8443" https://oauth2.googleapis.com/
   # Expected: TLS handshake succeeds through proxy
   ```
3. **Database, Redis, and DNS remain reachable**:
   ```bash
   sudo -u sub2api nc -zv <postgres-host> 5432
   sudo -u sub2api nc -zv <redis-host> 6379
   ```
4. **Application metric check**: Monitor direct-egress-blocked events (`sub2api_egress_blocked_direct_total`) — any non-zero rate indicates an account missing a proxy binding or a misconfigured caller attempting direct egress.
