"""
Phase 1 Pipeline Orchestrator
Wires together: RSSCollector → Deduplicator → TextExtractor → JSON output.

Run directly:
    python pipeline.py
    python pipeline.py --feeds-limit 5 --max-per-feed 10 --no-extraction
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent))
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "backend"))

from config.feeds import RSS_FEEDS, REQUEST_TIMEOUT, MAX_ARTICLES_FEED, USER_AGENT, OUTPUT_DIR
from core.models import CollectionResult
from core.rss_collector import RSSCollector
from core.text_extractor import TextExtractor
from core.deduplicator import Deduplicator

# ── Logging setup ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
) #logging settings
logger = logging.getLogger(__name__) #establishing the logger


# ─────────────────────────────────────────────────────────────────────────────
# Pipeline
# ─────────────────────────────────────────────────────────────────────────────

def run_pipeline(
    feeds: list[dict] | None = None, #feeds list
    max_per_feed: int = MAX_ARTICLES_FEED, #max articles per feed
    timeout: int = REQUEST_TIMEOUT, #timeout.
    do_extraction: bool = True,
    output_dir: str = OUTPUT_DIR, #output directory
    concurrency: int = 1,        # reserved for future async expansion
) -> CollectionResult: #the result will be a "CollectionResult" object
    """
    Execute the full Phase 1 pipeline.

    Returns a CollectionResult with all collected + enriched articles.
    """
    feeds = feeds or RSS_FEEDS #feeds
    result = CollectionResult(run_started_at=datetime.utcnow()) #

    # ── 1. RSS Collection ────────────────────────────────────────────────────
    logger.info("=" * 60) #logging
    logger.info("PHASE 1-A  RSS Collection") #logging
    logger.info(f"  Feeds: {len(feeds)}  |  Max per feed: {max_per_feed}") #logging
    logger.info("=" * 60) #logging

    collector = RSSCollector(
        timeout=timeout,
        max_per_feed=max_per_feed,
        user_agent=USER_AGENT,
    ) #creating the object of the class (I will understand later)
    articles, rss_stats = collector.collect(feeds)

    result.feeds_attempted = rss_stats["attempted"]
    result.feeds_succeeded = rss_stats["succeeded"]
    result.feeds_failed    = rss_stats["failed"]

    logger.info(
        f"\n[RSS DONE] {rss_stats['succeeded']}/{rss_stats['attempted']} feeds  "
        f"→ {len(articles)} raw articles\n"
    )

    # ── 2. Deduplication ─────────────────────────────────────────────────────
    logger.info("=" * 60) #logging
    logger.info("PHASE 1-B  Deduplication") #logging
    logger.info("=" * 60) #logging

    deduplicator = Deduplicator(title_similarity_threshold=0.75) #creating Deduplicator object
    articles, dupes_removed = deduplicator.deduplicate(articles)
    result.duplicates_removed = dupes_removed

    logger.info(f"[DEDUP DONE] Removed {dupes_removed} duplicates → {len(articles)} unique articles\n")

    # ── 3. Text Extraction ───────────────────────────────────────────────────
    if do_extraction:
        logger.info("=" * 60)
        logger.info("PHASE 1-C  Full Text Extraction")
        logger.info("=" * 60)

        extractor = TextExtractor(timeout=timeout)
        articles = extractor.extract_batch(articles)

        failures = sum(1 for a in articles if not a.extraction_success)
        result.extraction_failures = failures
        logger.info(
            f"\n[EXTRACT DONE] {len(articles) - failures}/{len(articles)} successful  "
            f"({failures} failures)\n"
        )
    else:
        logger.info("[EXTRACT SKIPPED] --no-extraction flag set")

    result.articles = articles
    result.run_ended_at = datetime.utcnow()

    # ── 4. Save output ───────────────────────────────────────────────────────
    _save_output(result, output_dir)

    # ── 5. Print summary ─────────────────────────────────────────────────────
    _print_summary(result)

    return result


# ─────────────────────────────────────────────────────────────────────────────
# Output helpers
# ─────────────────────────────────────────────────────────────────────────────

def _save_output(result: CollectionResult, output_dir: str) -> None:
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    # Full articles JSON
    articles_path = Path(output_dir) / f"articles_{ts}.json"
    payload = {
        "meta": result.summary_dict(),
        "articles": [a.to_dict() for a in result.articles],
    }
    articles_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    # Latest symlink-style copy for easy downstream access
    latest_path = Path(output_dir) / "articles_latest.json"
    latest_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    logger.info(f"[SAVED] {articles_path}")
    logger.info(f"[SAVED] {latest_path}  (latest alias)")


def _print_summary(result: CollectionResult) -> None:
    s = result.summary_dict()
    duration = (
        (result.run_ended_at - result.run_started_at).seconds
        if result.run_ended_at else 0
    )
    logger.info("\n" + "=" * 60)
    logger.info("PHASE 1 COMPLETE")
    logger.info("=" * 60)
    logger.info(f"  Duration           : {duration}s")
    logger.info(f"  Feeds              : {s['feeds_succeeded']}/{s['feeds_attempted']} OK")
    logger.info(f"  Articles collected : {s['total_articles']}")
    logger.info(f"  Duplicates removed : {s['duplicates_removed']}")
    logger.info(f"  Extraction success : {s['extraction_success_rate']}%")
    logger.info("=" * 60 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def _parse_args(): 
    p = argparse.ArgumentParser(description="News Intel — Phase 1 Pipeline")
    p.add_argument("--feeds-limit",  type=int,  default=None,
                   help="Limit number of feeds to process (useful for testing)")
    p.add_argument("--max-per-feed", type=int,  default=MAX_ARTICLES_FEED,
                   help=f"Max articles per feed (default: {MAX_ARTICLES_FEED})")
    p.add_argument("--timeout",      type=int,  default=REQUEST_TIMEOUT,
                   help=f"HTTP timeout in seconds (default: {REQUEST_TIMEOUT})")
    p.add_argument("--no-extraction",action="store_true",
                   help="Skip full-text extraction (faster, metadata only)")
    p.add_argument("--output-dir",   type=str,  default=OUTPUT_DIR,
                   help=f"Output directory (default: {OUTPUT_DIR})")
    return p.parse_args()


if __name__ == "__main__":
    args = _parse_args() #arguments
    feeds = RSS_FEEDS[:args.feeds_limit] if args.feeds_limit else RSS_FEEDS  #put a limit on RSS_FEEDS

    run_pipeline(
        feeds=feeds,
        max_per_feed=args.max_per_feed,
        timeout=args.timeout,
        do_extraction=not args.no_extraction,
        output_dir=args.output_dir,
    ) #the pipeline component
