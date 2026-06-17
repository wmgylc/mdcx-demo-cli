# mdcx-demo-cli

A minimal MDCx-style CLI demo for Japanese AV metadata scraping.

It keeps only the core flow:

1. Normalize a product number such as `bbi-138` to DMM search keys like `bbi00138` and `bbi138`.
2. Fetch DMM search HTML and extract exact matching detail URLs from links and Next.js script data.
3. Fetch detail pages from DMM-style and fallback sources.
4. Merge metadata field by field, matching MDCx's practical behavior: one source can provide title/actors/poster while another source fills outline/originalplot.
5. Parse title, actors, release date, maker, label, genres, poster URL, and synopsis.
6. Download `poster.jpg`.
7. Write a Kodi/Jellyfin-compatible `.nfo`.
8. For batch runs, limit concurrent tasks, stagger task starts, rate-limit each host, and retry transient HTTP failures.

If DMM has no exact result for the product number, the demo also tries official
sites, MGStage, JavDB API, Jav321, and JavBus. JavBus is intentionally treated
like MDCx's JavBus crawler: it is good for core metadata but does not provide a
synopsis. The synopsis is filled from sources such as DMM, official sites,
MGStage, JavDB API, or Jav321 when those pages expose one.

## Usage

Single product number:

```bash
python3 demo_mdcx_cli.py bbi-138 --out output
```

Multiple product numbers:

```bash
python3 demo_mdcx_cli.py bbi-138 iptd-398 --out output --concurrency 2 --thread-time 1 --host-rate 8 --retries 3
```

Numbers file:

```bash
python3 demo_mdcx_cli.py --numbers-file numbers.txt --out output
```

Rate-control options:

- `--concurrency`: maximum concurrent scrape tasks, default `10`.
- `--thread-time`: seconds between task starts, default `1.0`.
- `--host-rate`: maximum requests per second for each host, default `8.0`.
- `--retries`: retry attempts for HTTP `429/5xx` and network errors, default `3`.
- `--retry-base-delay`: base retry backoff in seconds, default `0.8`.

Expected output layout:

```text
output/
  BBI-138/
    BBI-138.nfo
    metadata.json
    poster.jpg
```

The search HTML is treated only as an index page. The actual metadata comes from
the matched detail page or a fallback detail page. The final record is a
field-level merge, not a single-page scrape.
