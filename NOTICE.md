# NOTICE

This repository is a modified version of Mercure
(<https://github.com/dunglas/mercure>), created by Kévin Dunglas and
contributors. Modifications have been made since 2026; see the git history for
details. The principal addition is the in-repo Redis/Valkey Streams transport
under `redistransport/` (which carries its own [NOTICE](redistransport/NOTICE.md)).

## License

Mercure and this modified version are licensed under the GNU Affero General
Public License, version 3 (AGPL-3.0). See [LICENSE](LICENSE) for the full text.
Upstream Mercure is licensed under AGPL-3.0-only with the Mercure Library
Exception (see [COPYRIGHT](COPYRIGHT)), which covers upstream's released code
only, not this fork's modifications.
As required by the AGPL, modifications to the hub are published here; software
that merely uses the hub — proprietary publishers and subscribers — is not
required to share its source (see [docs/reference/license.md](docs/reference/license.md)).
This public repository is the Corresponding Source for any networked deployment
of the modified hub (AGPL §13).

## Attribution

- Mercure protocol and reference hub — © Kévin Dunglas (<https://dunglas.fr>)
  and contributors; graphic design by Laury Sorriaux; sponsored by
  Les-Tilleuls.coop.
- The `redistransport/` module and the hub modifications in this fork — © their
  respective authors, licensed under AGPL-3.0-or-later.
