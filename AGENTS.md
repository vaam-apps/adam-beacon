# Working in adam-beacon

The relay server of the Another and Adam services (`adam-beacon`), its wire (`adam-beacon-wire`) and the copy of
`adam-service` it runs on. Other repositories pin a revision of this one, so a change here is a change to their wire.

Before you change anything, read:

1. [How we work](docs/how-we-work.md), the method every pull request follows.
2. The ADRs, which the maintainers keep. This repository's own are cited in code as `ADR-AB-NNNN`. The earlier ones that
   still govern the relay are cited as `ADR-NNNN`: ADR-0073 (what the relay does) and ADR-0068 (the edge in front of it).
   ADR-0081 is why this repository exists.
   An accepted ADR outranks a ticket, a pull request description or a comment.

Rules:

- Never change a wire or operational value without an ADR: HTTP paths, ports, header names, the media type, CBOR layouts, Redis
  keys and hash tags, config keys, error codes, metric names, the bearer audience and the files in `docs/adr/vectors/`. The wire
  lands here first, then each consumer bumps its pin.
- Load the `aa-ssdlc` skill before any change. Install it with `npx skills add vaam-apps/aa-ssdlc`.
- Code follows the `aa-hexagonal` skill: one port per kind of work, a facade over its adapters, a testkit per port. Only the root calls builders. Load it before you add a port, an adapter or a root. A move into ports changes no wire value.
- Run `just check` before pushing. CI calls `tools/ci/<job>.sh`; a new check goes into its script, never only into
  `.github/workflows/ci.yml`.
- The pull request description is the change record: fill `.github/pull_request_template.md`.
- This repository is public. Nothing about the business goes in: no prices, margins, customers, hosts or model ids. The keys in
  `docs/adr/vectors/` are made up and marked `test-only`.
