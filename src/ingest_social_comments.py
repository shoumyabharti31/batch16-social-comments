
#########################################################################
#
# Script name: ingest_social_comments.py
#
# Objective:
# Extract YouTube comments through the YouTube Data API, preserve raw
# responses, clean and standardize comment data, quarantine invalid
# records, calculate analytical features and load valid records into
# the PostgreSQL staging table.
#
# Created By: Shoumya Bharti
# Created Date: 28/12/2026
# Modified Date: 28/12/2026
#
# Comment:
# Reads API credentials, database connection details, extraction
# parameters and preprocessing rules from config/settings.ini.
# Raw API responses and rejected records are saved in the output
# directory. Execution details are logged to the console and log file.
#
# Prerequisites:
#   1. Python 3.10 or later.
#   2. Install dependencies:
#          pip install -r requirements.txt
#   3. Configure database credentials, YouTube API key and target
#      video ID in config/settings.ini.
#   4. Ensure PostgreSQL is running and the configured database exists.
#
# How to run:
#   1. Open the project root directory in the terminal.
#   2. Run:
#          python src/ingest_social_comments.py
#   3. Check output/raw_comments.json for the raw API responses.
#   4. Check output/quarantined_comments.csv for rejected records.
#   5. Check logs/social_ingestion.log for execution details.
#   6. Verify loaded records in the stg_social_comments table.
#
#########################################################################


#########################################################################
#
# PSEUDOCODE:
#
# Step 1: Import libraries and load centralized configuration.
# Step 2: Create runtime directories and configure logging.
# Step 3: Establish the database connection and initialize the schema.
# Step 4: Extract YouTube comments using API pagination.
# Step 5: Save raw responses and transform extracted records.
# Step 6: Clean text, standardize fields and remove duplicates.
# Step 7: Quarantine invalid records and generate analytical features.
# Step 8: Load valid records and perform reconciliation auditing.
#
#########################################################################


# << SECTION A: INITIALIZATION AND CONFIGURATION >>


# Step 1: Import required libraries.
# These modules support API access, data processing, file handling,
# database operations, logging and randomized request delays.

import configparser
import json
import logging
import random
import re
import sys
import time

from pathlib import Path

import pandas as pd

from bs4 import BeautifulSoup
from googleapiclient.discovery import build

from sqlalchemy import create_engine, URL, text
from sqlalchemy.exc import SQLAlchemyError


# Step 1a: Define project-level paths.
# BASE_DIR identifies the project root independently of the terminal's
# current working directory.

BASE_DIR = Path(__file__).resolve().parent.parent

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"


# Step 1b: Load configuration parameters.
# All credentials, file locations, extraction limits and preprocessing
# settings are read from the external INI configuration file.

def load_configuration():

    config = configparser.ConfigParser()

    if not CONFIG_FILE.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {CONFIG_FILE}"
        )

    config.read(CONFIG_FILE)

    required_sections = [
        "database",
        "paths",
        "extraction",
        "preprocessing"
    ]

    for section in required_sections:
        if not config.has_section(section):
            raise ValueError(
                f"Missing configuration section: [{section}]"
            )

    logging.info(
        "Configuration loaded from config/settings.ini"
    )

    return config


# Step 1c: Resolve configured paths.
# Relative paths are resolved from the project root rather than the
# directory from which the script is executed.

def resolve_path(config_value):

    path = Path(config_value)

    if not path.is_absolute():
        path = BASE_DIR / path

    return path


# << SECTION B: DIRECTORY MANAGEMENT AND LOGGING >>


# Step 2: Create runtime directories.
# The output and logs directories are created automatically when they
# do not already exist.

def create_runtime_directories():

    output_dir = BASE_DIR / "output"
    logs_dir = BASE_DIR / "logs"

    output_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    logging.info(
        "Runtime directories verified: output/ and logs/"
    )


# Step 2a: Configure dual-stream logging.
# Log messages are written simultaneously to standard output and
# the configured log file.

def setup_logging(log_file):

    log_file.parent.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(
                log_file,
                mode="a",
                encoding="utf-8"
            )
        ],
        force=True
    )

    logging.info(
        "Initialized ingestion pipeline."
    )


# << SECTION C: DATABASE INITIALIZATION >>


# Step 3: Establish the database connection.
# SQLAlchemy URL.create safely handles database credentials,
# including passwords containing special characters.

def create_database_engine(config):

    database = config["database"]

    connection_url = URL.create(
        drivername="postgresql+psycopg2",
        username=database["user"],
        password=database["password"],
        host=database["host"],
        port=database.getint("port"),
        database=database["dbname"]
    )

    engine = create_engine(
        connection_url,
        pool_pre_ping=True
    )

    # Verify that the database connection is available.

    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logging.info(
            "PostgreSQL database connection established."
        )

        return engine

    except SQLAlchemyError as error:

        # SQLite fallback is optional and must be explicitly enabled
        # using fallback_to_sqlite = true in the [database] section.

        fallback_enabled = database.getboolean(
            "fallback_to_sqlite",
            fallback=False
        )

        if not fallback_enabled:
            raise ConnectionError(
                "PostgreSQL connection failed. "
                "Check the database configuration and server."
            ) from error

        logging.warning(
            "PostgreSQL unavailable. Switching to SQLite fallback."
        )

        sqlite_dir = BASE_DIR / "data"
        sqlite_dir.mkdir(parents=True, exist_ok=True)

        sqlite_path = sqlite_dir / "social_ops.db"

        engine = create_engine(
            f"sqlite:///{sqlite_path.as_posix()}"
        )

        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logging.info(
            "SQLite fallback connection established."
        )

        return engine


# Step 3a: Initialize the staging table.
# The SQL definition is read from the external schema file and
# executed inside an explicit database transaction.

def initialize_database(engine, sql_file):

    if not sql_file.exists():
        raise FileNotFoundError(
            f"SQL schema file not found: {sql_file}"
        )

    schema_sql = sql_file.read_text(encoding="utf-8")

    with engine.begin() as conn:
        conn.exec_driver_sql(schema_sql)

    logging.info(
        "Database schema initialized using "
        "sql/create_social_comments_table.sql"
    )


# << SECTION D: YOUTUBE CONTENT EXTRACTION >>


# Step 4: Extract YouTube comments.
# The YouTube Data API retrieves top-level comments through the
# commentThreads endpoint. Pagination continues until the configured
# extraction limit is reached or no next page is available.

def fetch_youtube_comments(
    api_key,
    target_id,
    max_records,
    min_delay,
    max_delay
):

    youtube = build(
        "youtube",
        "v3",
        developerKey=api_key
    )

    extracted_records = []
    raw_responses = []

    next_page_token = None
    request_count = 0

    logging.info(
        "Extraction started. Target: YOUTUBE_API | "
        "Target ID: %s | Max Cap: %s",
        target_id,
        max_records
    )

    while len(extracted_records) < max_records:

        request_count += 1

        logging.info(
            "YouTube API request %s initiated.",
            request_count
        )

        request = youtube.commentThreads().list(
            part="snippet",
            videoId=target_id,
            maxResults=min(100, max_records - len(extracted_records)),
            pageToken=next_page_token
        )

        response = request.execute()

        raw_responses.append(response)

        items = response.get("items", [])

        for item in items:

            if len(extracted_records) >= max_records:
                break

            snippet = (
                item.get("snippet", {})
                .get("topLevelComment", {})
                .get("snippet", {})
            )

            extracted_records.append({
                "comment_id": item.get("id"),
                "source_platform": "YOUTUBE_API",
                "source_target_id": target_id,
                "author_name": snippet.get(
                    "authorDisplayName"
                ),
                "rating": None,
                "comment_date": snippet.get(
                    "publishedAt"
                ),
                "raw_text": snippet.get(
                    "textDisplay",
                    ""
                )
            })

        logging.info(
            "API request %s completed. Records collected: %s",
            request_count,
            len(extracted_records)
        )

        next_page_token = response.get("nextPageToken")

        if not next_page_token:
            logging.info(
                "No additional API pages available."
            )
            break

        # Pause between API requests to reduce request frequency.

        if len(extracted_records) < max_records:
            delay = random.uniform(min_delay, max_delay)

            logging.info(
                "Waiting %.2f seconds before the next API request.",
                delay
            )

            time.sleep(delay)

    logging.info(
        "Extraction complete. Fetched %s raw payload records "
        "across %s network requests.",
        len(extracted_records),
        request_count
    )

    return extracted_records, raw_responses, request_count


# Step 4a: Save raw API responses.
# The original API response payloads are preserved before any
# text cleaning or DataFrame transformations are performed.

def save_raw_responses(raw_responses, raw_json_file):

    raw_json_file.parent.mkdir(parents=True, exist_ok=True)

    with raw_json_file.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            raw_responses,
            file,
            indent=4,
            ensure_ascii=False
        )

    logging.info(
        "Raw snapshot saved to %s",
        raw_json_file.relative_to(BASE_DIR)
    )


# << SECTION E: TEXT CLEANING AND STANDARDIZATION >>


# Step 5: Convert extracted records into a DataFrame.
# A consistent tabular structure allows the same preprocessing
# operations to be applied across all extracted comments.

def create_dataframe(records):

    columns = [
        "comment_id",
        "source_platform",
        "source_target_id",
        "author_name",
        "rating",
        "comment_date",
        "raw_text"
    ]

    dataframe = pd.DataFrame(
        records,
        columns=columns
    )

    logging.info(
        "Created extraction DataFrame containing %s records.",
        len(dataframe)
    )

    return dataframe


# Step 5a: Normalize comment text.
# HTML elements, URLs and non-printable control characters are removed.
# Repeated spaces and line breaks are collapsed into single spaces.

def clean_comment_text(raw_text):

    if pd.isna(raw_text):
        return ""

    text_value = str(raw_text)

    # Extract readable text from HTML content.

    text_value = BeautifulSoup(
        text_value,
        "html.parser"
    ).get_text(separator=" ")

    # Remove URL hyperlinks.

    text_value = re.sub(
        r"https?://\S+|www\.\S+",
        "",
        text_value,
        flags=re.IGNORECASE
    )

    # Remove non-printable ASCII control characters.

    text_value = re.sub(
        r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]",
        "",
        text_value
    )

    # Collapse repeated whitespace.

    text_value = re.sub(
        r"\s+",
        " ",
        text_value
    ).strip()

    return text_value


# Step 5b: Standardize author names and dates.
# Missing author names are replaced with ANONYMOUS.
# Dates are converted to YYYY-MM-DD format. Invalid or missing dates
# remain NULL instead of causing the entire record to be rejected.

def standardize_fields(dataframe):

    dataframe["author_name"] = (
        dataframe["author_name"]
        .fillna("")
        .astype(str)
        .str.strip()
        .replace("", "ANONYMOUS")
    )

    dataframe["comment_date"] = pd.to_datetime(
        dataframe["comment_date"],
        errors="coerce",
        utc=True
    ).dt.date

    dataframe["cleaned_text"] = (
        dataframe["raw_text"]
        .apply(clean_comment_text)
    )

    logging.info(
        "Text normalization, author standardization "
        "and date harmonization completed."
    )

    return dataframe


# << SECTION F: DEDUPLICATION AND DATA QUALITY >>


# Step 6: Remove duplicate comments.
# Records are identified by comment_id. The first encountered record
# is retained, while subsequent duplicate occurrences are removed.

def remove_duplicates(dataframe):

    initial_count = len(dataframe)

    dataframe = dataframe.drop_duplicates(
        subset=["comment_id"],
        keep="first"
    ).copy()

    duplicate_count = initial_count - len(dataframe)

    logging.info(
        "Duplicate check completed. %s duplicate records dropped.",
        duplicate_count
    )

    return dataframe, duplicate_count


# Step 6a: Generate word counts for validation.
# Word counts are calculated from cleaned text before quarantine
# so that short comments can be identified consistently.

def calculate_word_count(dataframe):

    dataframe["word_count"] = (
        dataframe["cleaned_text"]
        .str.split()
        .str.len()
        .fillna(0)
        .astype(int)
    )

    return dataframe


# Step 6b: Separate invalid records.
# EMPTY_TEXT identifies comments without usable text.
# TOO_SHORT_SPAM identifies comments below the configured word limit.
# Missing numerical ratings are not considered invalid.

def quarantine_invalid_records(
    dataframe,
    min_word_count,
    quarantine_file
):

    empty_text = dataframe["cleaned_text"].eq("")

    short_text = (
        dataframe["word_count"] < min_word_count
    )

    dataframe["rejection_reason"] = ""

    dataframe.loc[
        empty_text,
        "rejection_reason"
    ] = "EMPTY_TEXT"

    dataframe.loc[
        ~empty_text & short_text,
        "rejection_reason"
    ] = "TOO_SHORT_SPAM"

    invalid_records = dataframe[
        dataframe["rejection_reason"] != ""
    ].copy()

    valid_records = dataframe[
        dataframe["rejection_reason"] == ""
    ].copy()

    # Keep the quarantine artifact limited to the required columns.

    quarantine_columns = [
        "comment_id",
        "source_platform",
        "author_name",
        "raw_text",
        "rejection_reason"
    ]

    invalid_records[quarantine_columns].to_csv(
        quarantine_file,
        index=False,
        encoding="utf-8"
    )

    logging.info(
        "Data quality check complete: %s records routed "
        "to quarantine.",
        len(invalid_records)
    )

    logging.info(
        "Quarantine artifact saved to %s",
        quarantine_file.relative_to(BASE_DIR)
    )

    return valid_records, invalid_records


# << SECTION G: FEATURE ENGINEERING >>


# Step 7: Generate analytical features.
# These features are calculated only for valid records that will
# be loaded into the staging table.

def generate_features(dataframe, flag_keywords):

    dataframe = dataframe.copy()

    # Character count measures the length of cleaned comment text.

    dataframe["char_count"] = (
        dataframe["cleaned_text"]
        .str.len()
    )

    # Word count measures whitespace-separated tokens.

    dataframe["word_count"] = (
        dataframe["cleaned_text"]
        .str.split()
        .str.len()
        .fillna(0)
        .astype(int)
    )

    # Match configured keywords without considering letter case.

    keywords = [
        keyword.strip()
        for keyword in flag_keywords.split(",")
        if keyword.strip()
    ]

    if keywords:

        keyword_pattern = "|".join(
            re.escape(keyword)
            for keyword in keywords
        )

        dataframe["keyword_flag"] = (
            dataframe["cleaned_text"]
            .str.contains(
                keyword_pattern,
                case=False,
                regex=True,
                na=False
            )
        )

    else:
        dataframe["keyword_flag"] = False

    dataframe["keyword_flag"] = (
        dataframe["keyword_flag"].astype(bool)
    )

    logging.info(
        "Feature engineering completed. "
        "Generated char_count, word_count and keyword_flag."
    )

    return dataframe


# << SECTION H: DATABASE LOADING AND RECONCILIATION >>


# Step 8: Load valid records into the staging table.
# The existing table contents are cleared and the new records are
# inserted within one transaction. If insertion fails, the transaction
# is rolled back, preventing a partially completed replacement.

def load_to_database(engine, dataframe):

    database_columns = [
        "comment_id",
        "source_platform",
        "source_target_id",
        "author_name",
        "rating",
        "comment_date",
        "cleaned_text",
        "char_count",
        "word_count",
        "keyword_flag"
    ]

    load_dataframe = dataframe[
        database_columns
    ].copy()

    # Convert missing database values into Python None.

    load_dataframe = load_dataframe.astype(object)

    load_dataframe = load_dataframe.where(
        pd.notna(load_dataframe),
        None
    )

    with engine.begin() as conn:

        conn.execute(
            text("DELETE FROM stg_social_comments")
        )

        if not load_dataframe.empty:

            load_dataframe.to_sql(
                name="stg_social_comments",
                con=conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=500
            )

    loaded_count = len(load_dataframe)

    logging.info(
        "Successfully loaded %s cleansed records "
        "into stg_social_comments.",
        loaded_count
    )

    return loaded_count


# Step 8a: Reconcile extraction and loading counts.
# The audit verifies that every fetched record is accounted for as
# either loaded, quarantined or removed as a duplicate.

def reconcile_records(
    fetched_rows,
    loaded_rows,
    quarantined_rows,
    duplicate_rows
):

    accounted_rows = (
        loaded_rows
        + quarantined_rows
        + duplicate_rows
    )

    balanced = fetched_rows == accounted_rows

    status = "BALANCED" if balanced else "UNBALANCED"

    logging.info(
        "Audit Reconciliation: Fetched (%s) == "
        "Loaded (%s) + Quarantined (%s) + "
        "Duplicates (%s). Status: %s",
        fetched_rows,
        loaded_rows,
        quarantined_rows,
        duplicate_rows,
        status
    )

    if not balanced:
        raise ValueError(
            "Reconciliation failed. "
            f"Fetched: {fetched_rows}, "
            f"Accounted: {accounted_rows}"
        )


# << SECTION I: MAIN EXECUTION CONTROL >>


# Step 8b: Execute the complete ingestion pipeline.
# This function coordinates configuration, extraction, cleaning,
# quality checks, database loading and reconciliation.

def main():

    engine = None

    try:

        # Load configuration and initialize runtime directories.

        config = load_configuration()

        paths = config["paths"]
        extraction = config["extraction"]
        preprocessing = config["preprocessing"]

        raw_json_file = resolve_path(
            paths["raw_json_file"]
        )

        quarantine_file = resolve_path(
            paths["quarantine_csv"]
        )

        sql_file = resolve_path(
            paths["sql_init_file"]
        )

        log_file = resolve_path(
            paths["log_file"]
        )

        create_runtime_directories()
        setup_logging(log_file)

        logging.info(
            "Configuration and runtime initialization completed."
        )

        # Validate extraction parameters.

        max_records = extraction.getint("max_records")

        if not 50 <= max_records <= 100:
            raise ValueError(
                "max_records must be between 50 and 100."
            )

        min_delay = extraction.getfloat("min_delay_sec")
        max_delay = extraction.getfloat("max_delay_sec")

        if min_delay < 0 or max_delay < min_delay:
            raise ValueError(
                "Invalid API request delay configuration."
            )

        api_key = extraction["youtube_api_key"].strip()
        target_id = extraction["target_id"].strip()

        if not api_key or api_key == "YOUR_YOUTUBE_API_KEY":
            raise ValueError(
                "Configure a valid YouTube API key "
                "in config/settings.ini."
            )

        if not target_id or target_id == "REPLACE_WITH_PUBLIC_VIDEO_ID":
            raise ValueError(
                "Configure a valid YouTube video ID "
                "in config/settings.ini."
            )

        # Initialize the database and staging schema.

        engine = create_database_engine(config)

        initialize_database(
            engine,
            sql_file
        )

        # Extract comments and preserve their raw API responses.

        records, raw_responses, request_count = (
            fetch_youtube_comments(
                api_key,
                target_id,
                max_records,
                min_delay,
                max_delay
            )
        )

        fetched_rows = len(records)

        save_raw_responses(
            raw_responses,
            raw_json_file
        )

        # Convert extracted comments into a DataFrame.

        dataframe = create_dataframe(records)

        # Clean text and standardize fields.

        dataframe = standardize_fields(dataframe)

        # Remove duplicate comment identifiers.

        dataframe, duplicate_rows = remove_duplicates(
            dataframe
        )

        # Calculate word counts before quality validation.

        dataframe = calculate_word_count(dataframe)

        # Separate valid records from quarantined records.

        valid_records, quarantined_records = (
            quarantine_invalid_records(
                dataframe,
                preprocessing.getint(
                    "min_word_count",
                    fallback=3
                ),
                quarantine_file
            )
        )

        # Generate analytical features for valid records.

        valid_records = generate_features(
            valid_records,
            preprocessing.get(
                "flag_keywords",
                fallback=""
            )
        )

        # Load cleansed records into the database.

        loaded_rows = load_to_database(
            engine,
            valid_records
        )

        quarantined_rows = len(quarantined_records)

        # Verify the final record counts.

        reconcile_records(
            fetched_rows,
            loaded_rows,
            quarantined_rows,
            duplicate_rows
        )

        logging.info(
            "Social comments ingestion pipeline completed successfully."
        )

    except Exception:

        logging.exception(
            "Social comments ingestion pipeline failed."
        )

        raise

    finally:

        if engine is not None:
            engine.dispose()

            logging.info(
                "Database engine resources released."
            )


# Execute the pipeline only when this file is run directly.

if __name__ == "__main__":
    main()
