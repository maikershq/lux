# Lux Logo Rationale

## Brand Job

Make developers, node operators, and agents remember **lux** as **Solana without the weight**: a `6.52 MiB`, `~20 MiB` RAM super-light client that reads directly from the network with quorum verification and writes straight to current leaders over mTLS QUIC.

Theme: **"Light as light."** — featherweight in footprint, photonic in speed and clarity.

## Visual Idea

**Folded Ribbon L**: a single, continuous, weightless ribbon of light folding gracefully into an abstract lowercase/geometric `L`.

- Two crisp negative-space crease channels give the ribbon natural optical fold depth without gradients, drop shadows, or 3D clutter.
- A restrained **Alpenglow Gold** (`#E8B95A` on Obsidian / `#D49A2A` on Paper) under-facet catches warm light along the lower horizon, referencing Solana's Alpenglow finality while grounding the mark horizontally.
- The custom-drawn lowercase `lux` wordmark uses standalone geometric vector paths (zero external font dependency), harmonizing its clean optical weight with the ribbon's silhouette.

## System

- **Primary** ([`lux-primary.svg`](./lux-primary.svg)): Obsidian ink (`#090A0C`) + Warm Gold (`#D49A2A`) for Optical Paper (`#F5F3EE`) and white backgrounds.
- **Inverse (Flagship Dark)** ([`lux-inverse.svg`](./lux-inverse.svg)): Photon White (`#F6F7F9`) + Alpenglow Gold (`#E8B95A`) on Obsidian (`#090A0C`).
- **Mono** ([`lux-mono.svg`](./lux-mono.svg)): Single-color `currentColor` mark; negative-space fold channels preserve full silhouette without color.
- **Small / Favicon** ([`lux-small.svg`](./lux-small.svg)): `64x64` Obsidian rounded tile with optically widened fold channels tested down to `16px`.
- **Animated** ([`lux-animated.svg`](./lux-animated.svg)): `1.3s` pure CSS unfold reveal (upper ribbon -> horizontal sweep -> Alpenglow facet) resting on the exact static mark, with `@media (prefers-reduced-motion: reduce)` instant static fallback.
- **Lockups & Avatar**: [`lux-lockup.svg`](./lux-lockup.svg), [`lux-lockup-on-light.svg`](./lux-lockup-on-light.svg), [`lux-lockup-stacked.svg`](./lux-lockup-stacked.svg), [`lux-avatar.svg`](./lux-avatar.svg), and standalone wordmarks.

## Why This Should Work

- **Ownable silhouette**: Avoids Solana neon purple/green gradients, generic lightning bolts, AI sparkles, and boxy developer-tool clichés.
- **Scales cleanly**: Recognizable at `16px` favicon, monochrome print/stitching, terminal headers, and large editorial surfaces.
- **Clear meaning**: Communicates weightless flow ("light as light") and direct curved redirection (straight to leader) in one gesture.

## Risks

- **Trademark**: Not cleared; run a professional trademark search in relevant software/infrastructure classes before commercial launch or registration.
- **Recognition**: Because `lux` is a fresh brand, pair the mark with the `lux` wordmark (`lux-lockup.svg` / `lux-lockup-on-light.svg`) on first exposure before using the standalone icon.
- **Usage**: Do not apply rainbow gradients, drop shadows, outer glow filters, or rotate/stretch the fold angles; keep at least `25%` of mark width clearspace on all four sides.
