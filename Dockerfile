FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    CONFIG_DIR=/config PORT=47823 TZ=Europe/Berlin

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
 && apt-get update && apt-get install -y --no-install-recommends tzdata curl ffmpeg && rm -rf /var/lib/apt/lists/*


# F1180: the reader of the lettering on covers (170 MB). Without it the tool runs and says so once in the log
COPY requirements-cover.txt .
RUN pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: -r requirements-cover.txt

COPY abs_ratings.py role_proofs.py comic_records.py twin_rows.py graphic_audio.py rating_block.py audio_year.py text_ends.py text_owner.py genre_order.py abs_series.py abs_undo.py abs_apply.py recorder.py year_source.py year_origin.py year_imprint.py year_order.py source_state.py source_health.py missing_series.py abs_verify.py net_guard.py chapter_audio.py chapter_ends.py chapter_marks.py chapter_verdict.py chapter_titles.py row_front.py chapter_check.py embed_new.py new_books.py more_books.py decide358.py row_names.py brake.py swings.py main_fields.py spoken_narrators.py proven_editions.py ebook_meta.py ebook_content.py authors_meta.py stock_check.py ebook_match.py anthologies.py settle.py empty_entries.py ebook_replaced.py text_chapters.py text_merge.py text_fill.py missing_chapters.py track_lists.py cover_text.py spoken_check.py apple_text.py first_run.py first_proofs.py first_kinds.py series_proofs.py series_places.py volume_parts.py series_watch.py final_check.py vsi_numbers.py first_credits.py kept_answers.py kept_matches.py folder_covers.py franchise_place.py stray_records.py recording_isbns.py author_sources.py audio_rules.py manga_meta.py weekly_check.py pulse.py hand_covers.py scan_memory.py one_write.py cover_proofs.py cover_refused.json ./
COPY webui ./webui

ARG VERSION=dev
ENV APP_VERSION=$VERSION
VOLUME ["/config"]
EXPOSE 47823
HEALTHCHECK --interval=2m --timeout=10s --start-period=30s CMD curl -fsS "http://127.0.0.1:${PORT}/health" || exit 1
CMD ["python", "-m", "webui.app"]
