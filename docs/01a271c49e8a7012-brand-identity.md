---
id: 01a271c49e8a7012
date: 2026-12-14
type: brand
status: active
---

# Lux Brand Identity Guidelines

**Theme**: *Light as light.*  
**Subline**: *Solana without the weight.*

![Lux Brand Board](../assets/brand/lux-brand-board.png)

## 1. Brand Strategy

`lux` connects directly to the Solana network without validator bloat or paid RPC intermediaries: a single `6.52 MiB` stripped Rust binary running in `~20 MiB` RAM with quorum-verified P2P reads, Alpenglow BLS12-381 finality verification, and direct current-leader mTLS QUIC writes.

The identity translates **"Light as light."** along two simultaneous dimensions:

- **Weightlessness**: Minimal footprint, calm negative space, zero visual clutter, and effortless fluid geometry.
- **Photonic clarity**: Direct curved redirection of light, sharp optical contrast on deep Obsidian, and a single restrained Alpenglow Gold horizon accent.

## 2. Mark System — Folded Ribbon L

The flagship mark is the **Folded Ribbon L**: one continuous, weightless silk-light ribbon folding gracefully into an abstract `L`, grounded by a flat warm Alpenglow Gold under-facet separated by crisp negative-space crease channels.

| Variant | File | Role & Surface |
| --- | --- | --- |
| Inverse (Flagship Dark) | [`lux-inverse.svg`](../assets/brand/logo/lux-inverse.svg) | Photon White + Alpenglow Gold on Obsidian (`#090A0C`) |
| Primary (Light) | [`lux-primary.svg`](../assets/brand/logo/lux-primary.svg) | Obsidian Ink + Warm Gold on Optical Paper (`#F5F3EE`) or white |
| Monochrome | [`lux-mono.svg`](../assets/brand/logo/lux-mono.svg) | Single-color `currentColor`; negative-space creases preserve the silhouette without color |
| Small / Favicon | [`lux-small.svg`](../assets/brand/logo/lux-small.svg) | `64x64` Obsidian rounded tile with optically widened fold channels (`16px`–`64px`) |
| Animated Reveal | [`lux-animated.svg`](../assets/brand/logo/lux-animated.svg) | `1.3s` CSS-only light unfold resting on the static mark; respects `prefers-reduced-motion` |
| Avatar / App Icon | [`lux-avatar.svg`](../assets/brand/logo/lux-avatar.svg) | `512x512` Obsidian rounded tile for repositories, launchers, and social avatars |
| Lockups | [`lux-lockup.svg`](../assets/brand/logo/lux-lockup.svg), [`lux-lockup-on-light.svg`](../assets/brand/logo/lux-lockup-on-light.svg), [`lux-lockup-stacked.svg`](../assets/brand/logo/lux-lockup-stacked.svg) | Mark paired horizontally or vertically with the custom-drawn vector `lux` wordmark |
| Wordmarks | [`lux-wordmark.svg`](../assets/brand/logo/lux-wordmark.svg), [`lux-wordmark-on-light.svg`](../assets/brand/logo/lux-wordmark-on-light.svg), [`lux-wordmark-mono.svg`](../assets/brand/logo/lux-wordmark-mono.svg) | Standalone lowercase geometric vector lettering (zero external font dependency) |

Open [`assets/brand/logo/brand-preview.html`](../assets/brand/logo/brand-preview.html) locally to inspect all 12 vector variants, `16px`–`128px` legibility checks, context cards, and the CSS reveal animation. See [`assets/brand/logo/brand-rationale.md`](../assets/brand/logo/brand-rationale.md) for rationale and trademark caveat.

### Clearspace & Minimum Sizes

- **Clearspace**: Maintain at least `25%` of the mark's width free of competing text, borders, or icons on all four sides.
- **Minimum size**: Use [`lux-small.svg`](../assets/brand/logo/lux-small.svg) below `32px`; minimum recommended standalone icon size is `16px`.
- **First exposure**: Introduce `lux` with [`lux-lockup.svg`](../assets/brand/logo/lux-lockup.svg) or [`lux-lockup-on-light.svg`](../assets/brand/logo/lux-lockup-on-light.svg) before relying on the standalone icon.

## 3. Color System — Dark Optical Lab

Canonical tokens live in [`assets/brand/tokens/tokens.css`](../assets/brand/tokens/tokens.css) and [`assets/brand/tokens/tokens.json`](../assets/brand/tokens/tokens.json).

| Token | Name | Hex | Role |
| --- | --- | --- | --- |
| `--lux-obsidian` | Obsidian | `#090A0C` | Primary dark background and light-mode ink |
| `--lux-surface` | Surface | `#12151B` | Elevated panels, terminal frames, UI pills |
| `--lux-border` | Border | `#232833` | Hairline rules and dark tile bezels |
| `--lux-photon` | Photon White | `#F6F7F9` | Primary ribbon mark and headings on dark |
| `--lux-muted` | Muted | `#98A0AE` | Secondary metadata and quiet captions |
| `--lux-gold` | Alpenglow Gold | `#E8B95A` | Under-facet accent and active signal highlight on dark |
| `--lux-gold-on-light` | Warm Gold (Light) | `#D49A2A` | Under-facet accent calibrated for contrast on light paper |
| `--lux-paper` | Optical Paper | `#F5F3EE` | Primary light background for editorial and print surfaces |

## 4. Typography & Motion

- **Wordmark**: Always use the vector paths in `lux-wordmark*.svg` — never re-typeset the brand lockup in a substitute font.
- **UI & Headings**: Clean neo-grotesque sans (`Inter`, `"Geist"`, `ui-sans-serif`, `system-ui`). Keep headlines calm, short, and tightly tracked.
- **CLI & Telemetry**: Tabular monospace (`"JetBrains Mono"`, `ui-monospace`, `SFMono-Regular`, `Menlo`) for commands, slots, latencies, and hex tokens.
- **Motion**: Use smooth `cubic-bezier(0.22, 1, 0.36, 1)` ease-out transitions (`900ms`–`1500ms`) that settle cleanly onto the static mark. Always honor `prefers-reduced-motion: reduce`.

## 5. Social Preview & Usage Guardrails

- **GitHub Social Card** (`1280x640`): [`assets/brand/lux-social-card.png`](../assets/brand/lux-social-card.png).
- **Do**: Keep surfaces quiet with generous negative space; use flat fills and subtle optical hairlines.
- **Do not**: Apply neon purple/green gradients, outer glow filters, drop shadows, 3D bevels, or stretch/rotate the Folded Ribbon L.
