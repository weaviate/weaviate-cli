import base64
import importlib.resources as resources
import json
import math
import random
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Union, Any, Tuple

import click
import numpy as np
import weaviate.classes.config as wvc
from faker import Faker
from weaviate import WeaviateClient
from weaviate.classes.query import Filter
from weaviate.classes.query import MetadataQuery
from weaviate.collections import Collection
from weaviate.collections.classes.tenants import TenantActivityStatus

from weaviate_cli.defaults import (
    MAX_OBJECTS_PER_BATCH,
    QUERY_MAXIMUM_RESULTS,
    MAX_WORKERS,
    CreateDataDefaults,
    CreateTenantsDefaults,
    QueryDataDefaults,
    UpdateDataDefaults,
    DeleteDataDefaults,
)
from weaviate_cli.utils import pp_objects, vector_index_dropped

PROPERTY_NAME_MAPPING = {
    "releaseDate": "release_date",
    "originalLanguage": "original_language",
    "productionCountries": "production_countries",
    "spokenLanguages": "spoken_languages",
}


class _ErrorTracker:
    """
    Tracks total failures and a FIFO of up to N unique error messages.
    Uniqueness is by message text; adjust `key = msg` if you want a stricter key.
    """

    def __init__(self, max_examples: int = 10) -> None:
        self.total: int = 0
        self._seen: set = set()
        self.examples: deque = deque(maxlen=max_examples)

    def add_failed_objects(self, failed_objects) -> None:
        if not failed_objects:
            return
        for fo in failed_objects:
            self.total += 1
            msg = getattr(fo, "message", "") or ""
            key = msg  # could be (msg, getattr(fo, "status_code", None))
            if key not in self._seen:
                self._seen.add(key)
                self.examples.append((getattr(fo, "original_uuid", None), msg))


# Constants for data generation optimization

MOVIE_GENRES = [
    "Action",
    "Adventure",
    "Animation",
    "Comedy",
    "Crime",
    "Documentary",
    "Drama",
    "Family",
    "Fantasy",
    "History",
    "Horror",
    "Music",
    "Mystery",
    "Romance",
    "Science Fiction",
    "Thriller",
    "War",
    "Western",
]

MOVIE_KEYWORDS = [
    "love",
    "revenge",
    "suspense",
    "thriller",
    "hero",
    "villain",
    "journey",
    "quest",
    "discovery",
    "betrayal",
    "friendship",
    "family",
    "war",
    "peace",
    "survival",
    "aliens",
    "future",
    "past",
    "magic",
    "technology",
    "robots",
    "artificial intelligence",
    "space",
    "ocean",
    "mountains",
    "city",
    "rural",
    "coming of age",
    "disaster",
    "conspiracy",
    "time travel",
    "dystopia",
    "utopia",
    "zombies",
    "vampires",
    "werewolves",
    "ghosts",
    "haunted",
    "musical",
    "comedy",
    "tragedy",
    "redemption",
    "sacrifice",
    "politics",
    "religion",
    "heist",
    "chase",
]

LANGUAGES = [
    {"iso_639_1": "en", "name": "English"},
    {"iso_639_1": "es", "name": "Spanish"},
    {"iso_639_1": "fr", "name": "French"},
    {"iso_639_1": "de", "name": "German"},
    {"iso_639_1": "it", "name": "Italian"},
    {"iso_639_1": "ja", "name": "Japanese"},
    {"iso_639_1": "ko", "name": "Korean"},
    {"iso_639_1": "zh", "name": "Chinese"},
    {"iso_639_1": "hi", "name": "Hindi"},
    {"iso_639_1": "ru", "name": "Russian"},
    {"iso_639_1": "pt", "name": "Portuguese"},
    {"iso_639_1": "ar", "name": "Arabic"},
]

COUNTRIES = [
    {"iso_3166_1": "US", "name": "United States of America"},
    {"iso_3166_1": "GB", "name": "United Kingdom"},
    {"iso_3166_1": "CA", "name": "Canada"},
    {"iso_3166_1": "AU", "name": "Australia"},
    {"iso_3166_1": "FR", "name": "France"},
    {"iso_3166_1": "DE", "name": "Germany"},
    {"iso_3166_1": "IT", "name": "Italy"},
    {"iso_3166_1": "JP", "name": "Japan"},
    {"iso_3166_1": "KR", "name": "South Korea"},
    {"iso_3166_1": "CN", "name": "China"},
    {"iso_3166_1": "IN", "name": "India"},
    {"iso_3166_1": "BR", "name": "Brazil"},
    {"iso_3166_1": "MX", "name": "Mexico"},
]

STATUSES = ["Released", "In Production", "Post Production", "Planned", "Cancelled"]


def generate_movie_object(is_update: bool = False, seed: Optional[int] = None) -> Dict:
    """Generate a single movie object - standalone function for parallel processing"""
    # Set seed if provided for deterministic generation
    if seed is not None:
        random.seed(seed)
        fake = Faker()
        fake.seed_instance(seed)
    else:
        fake = Faker()

    # Generate a realistic release date
    date = datetime.now() - timedelta(days=random.randint(0, 20 * 365))
    release_date = date.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Select random language codes for spoken languages
    num_spoken_languages = random.randint(1, 3)
    spoken_languages = random.sample(LANGUAGES, num_spoken_languages)

    # Select random countries for production
    num_production_countries = random.randint(1, 3)
    production_countries = random.sample(COUNTRIES, num_production_countries)

    # Select a random original language
    original_language = random.choice(LANGUAGES)

    # Generate random movie keywords
    num_keywords = random.randint(3, 8)
    keywords = " ".join(random.sample(MOVIE_KEYWORDS, num_keywords))

    # Select random genres
    num_genres = random.randint(1, 4)
    genres = " ".join(random.sample(MOVIE_GENRES, num_genres))

    # Generate a movie title with proper capitalization
    title = fake.catch_phrase()

    # Generate blob data to simulate an image
    cover_image = base64.b64encode(fake.binary(10)).decode("utf-8")

    # Prefix for update operations
    prefix = "updated-" if is_update else ""

    return {
        "title": f"{prefix}{title}",
        "genres": f"{prefix}{genres}",
        "keywords": f"{prefix}{keywords}",
        "director": f"{prefix}{fake.name()}",
        "popularity": float(random.randint(1, 200)),
        "runtime": str(random.randint(70, 210)),  # Movie runtime in minutes
        "cast": f"{prefix}{fake.name()} {fake.name()} {fake.name()}",
        "originalLanguage": original_language["iso_639_1"],
        "tagline": f"{prefix}{fake.sentence()}",
        "budget": random.randint(1_000_000, 250_000_000),
        "releaseDate": release_date,
        "revenue": random.randint(1_000_000, 2_000_000_000),
        "status": random.choice(STATUSES),
        "spokenLanguages": spoken_languages,
        "productionCountries": production_countries,
        "coverImage": cover_image,
    }


def _streaming_generate_chunk(args) -> List[Dict]:
    chunk_size, base_seed, start_index, is_update = args
    results: List[Dict] = []
    for i in range(chunk_size):
        seed = (base_seed + start_index + i) if base_seed is not None else None
        results.append(generate_movie_object(is_update, seed))
    return results


class DataManager:
    def __init__(self, client: WeaviateClient):
        self.client = client
        self.fake = Faker()
        # Seed the Faker instance for reproducibility
        Faker.seed(42)

    def __producer_consumer_ingest(
        self,
        collection: Collection,
        num_objects: int,
        vectorizer: str,
        vector_dimensions: int,
        client_side_named_vectors: Optional[List[str]],
        uuid: Optional[str],
        dynamic_batch: bool,
        batch_size: int,
        concurrent_requests: int,
        multi_vector: bool,
        skip_seed: bool,
        verbose: bool,
        multi_vector_names: Optional[Set[str]] = None,
    ) -> Tuple[int, List, _ErrorTracker]:
        """Memory-safe producer→queue ingestion with two clear modes:
        - dynamic_batch=True: Fast streaming generation via multiprocessing feeding a single dynamic batcher.
        - dynamic_batch=False: Modest thread producers + single fixed_size batcher (which handles HTTP concurrency).

        Parameters
        ----------
        collection : Collection
            Target Weaviate collection into which the generated objects will be ingested.
        num_objects : int
            Total number of objects to create and send to the collection. Must be a
            non-negative integer.
        vectorizer : str
            Vectorizer configuration of the collection. If set to ``"none"``, vectors
            are generated client-side; otherwise vectors are expected to be computed
            server-side and ``vector`` fields are omitted from the payload.
        vector_dimensions : int
            Dimensionality of the generated vector(s) when ``vectorizer == "none"``.
            Should match the collection configuration for the relevant vectorizer(s).
        client_side_named_vectors : Optional[List[str]]
            Optional list of named vector keys that require client-side vector
            generation. If ``None``, a single unnamed vector is generated. If
            provided, one vector per name is generated (or multiple per name when
            ``multi_vector`` is ``True``).
        uuid : Optional[str]
            Optional fixed UUID to assign to all generated objects. If ``None``, UUIDs
            are generated automatically per object.
        dynamic_batch : bool
            When ``True``, use a single dynamically-sized batcher fed by a fast
            multiprocessing producer. When ``False``, use modest thread-based
            producers with a fixed-size batcher that manages HTTP concurrency.
        batch_size : int
            Target number of objects per batch when ``dynamic_batch`` is ``False``.
            Must be a positive integer. In dynamic mode this may still serve as a
            hint or upper bound for batch sizing, depending on the batcher
            implementation.
        concurrent_requests : int
            Maximum number of concurrent HTTP requests the batcher is allowed to
            issue. Must be a positive integer. Higher values increase throughput at
            the cost of additional client and server resource usage.
        multi_vector : bool
            If ``True`` and ``named_vectors`` is provided, generates multiple vectors
            per named vector (e.g. a list of vectors for each name). If ``False``,
            generates a single vector per named vector or a single unnamed vector.
        skip_seed : bool
            If ``True``, do not fix the random seed, resulting in non-deterministic
            object and vector generation across runs. If ``False``, a base seed is
            used for reproducible generation.
        verbose : bool
            If ``True``, enable more verbose progress and error reporting during the
            ingestion process.
        multi_vector_names : Optional[Set[str]]
            Named vectors whose index accepts multi-vectors. When ``multi_vector`` is
            ``True``, only these get a multi-vector and the others get a single vector.
            ``None`` or empty means every named vector gets a multi-vector.
        Returns
        -------
        Tuple[int, List, _ErrorTracker]
            A tuple containing:
            - the number of successfully ingested objects,
            - a list of objects that failed ingestion (if any),
            - an internal error tracker with details and examples of failures.
        """
        from queue import Queue, Empty
        import threading

        failed_objects: List = []
        error_tracker = _ErrorTracker(max_examples=10)

        # Early return for zero objects to prevent hang in fixed-size mode
        if num_objects <= 0:
            return 0, failed_objects, error_tracker

        # Shared helper: build vector payload according to vectorizer configuration
        def build_vector() -> (
            Optional[
                Union[List[float], Dict[str, Union[List[float], List[List[float]]]]]
            ]
        ):
            if client_side_named_vectors is not None:
                if len(client_side_named_vectors) == 0:
                    return None
                return {
                    name: (
                        [
                            (2 * np.random.rand(vector_dimensions) - 1).tolist(),
                            (2 * np.random.rand(vector_dimensions) - 1).tolist(),
                        ]
                        if multi_vector
                        and (not multi_vector_names or name in multi_vector_names)
                        else (2 * np.random.rand(vector_dimensions) - 1).tolist()
                    )
                    for name in client_side_named_vectors
                }
            if vectorizer != "none":
                return None
            return (2 * np.random.rand(vector_dimensions) - 1).tolist()

        base_seed: Optional[int] = 42 if not skip_seed else None

        # --- Dynamic mode: multiprocessing producer → single dynamic batch consumer ---
        if dynamic_batch:
            import multiprocessing as mp

            gen_chunk_size = max(2000, batch_size * 10)
            max_prefetch_chunks = 4
            producer_processes = min(
                max(1, (mp.cpu_count() or 4)), concurrent_requests, 16
            )
            if verbose:
                print(
                    f"Dynamic mode: streaming with {producer_processes} generator processes, chunk_size={gen_chunk_size}, prefetch={max_prefetch_chunks}"
                )

            q: Queue[Optional[List[Dict]]] = Queue(maxsize=max_prefetch_chunks)
            consumed = 0
            consumed_lock = threading.Lock()
            feeder_error: Optional[Exception] = None
            feeder_error_lock = threading.Lock()

            num_chunks = math.ceil(num_objects / gen_chunk_size)
            task_args: List[Tuple[int, Optional[int], int, bool]] = []
            for chunk_idx in range(num_chunks):
                start_index = chunk_idx * gen_chunk_size
                size = min(gen_chunk_size, num_objects - start_index)
                if size > 0:
                    task_args.append((size, base_seed, start_index, False))

            def feeder() -> None:
                nonlocal feeder_error
                try:
                    with mp.Pool(processes=producer_processes) as pool:
                        for chunk in pool.imap(_streaming_generate_chunk, task_args):
                            q.put(chunk)
                except Exception as e:
                    with feeder_error_lock:
                        feeder_error = e
                    if verbose:
                        click.echo(f"Error in feeder thread: {e}", err=True)
                finally:
                    # Always signal completion to the consumer, even on error.
                    try:
                        q.put(None)
                    except Exception:
                        # Best-effort; if the queue is unavailable, just ignore.
                        pass

            def consumer() -> None:
                nonlocal consumed
                start_time = time.time()
                last_log = start_time
                with collection.batch.dynamic() as batch:
                    while True:
                        try:
                            chunk = q.get(timeout=0.5)
                        except Empty:
                            continue
                        if chunk is None:
                            break
                        for item in chunk:
                            vec = build_vector()
                            if vec is None:
                                batch.add_object(properties=item, uuid=uuid)
                            else:
                                batch.add_object(properties=item, uuid=uuid, vector=vec)
                            with consumed_lock:
                                consumed += 1
                        if verbose and time.time() - last_log >= 2.0:
                            elapsed = time.time() - start_time
                            with consumed_lock:
                                current_consumed = consumed
                            qps = current_consumed / elapsed if elapsed > 0 else 0
                            print(
                                f"Submitted {current_consumed}/{num_objects} (~{qps:.0f} obj/s), chunks_in_queue={q.qsize()}"
                            )
                            last_log = time.time()

                # After context manager, best-effort failed_objects
                if getattr(collection.batch, "failed_objects", None):
                    failed_objects.extend(collection.batch.failed_objects)
                    error_tracker.add_failed_objects(collection.batch.failed_objects)

            feeder_t = threading.Thread(target=feeder, daemon=True)
            consumer_t = threading.Thread(target=consumer, daemon=True)
            feeder_t.start()
            consumer_t.start()
            feeder_t.join()
            consumer_t.join()

            # Report any feeder errors that occurred
            if feeder_error:
                error_msg = (
                    "Feeder thread encountered an exception during data generation"
                )
                if verbose:
                    click.echo(f"{error_msg}: {feeder_error}", err=True)
                else:
                    click.echo(f"{error_msg}. Use --verbose for details.", err=True)
                # Add to error tracker for consistency
                error_tracker.total += 1
                error_tracker.examples.append((None, str(feeder_error)))

            return consumed, failed_objects, error_tracker

        # --- Fixed-size mode ---
        q: Queue[Optional[Dict]] = Queue(maxsize=max(1, batch_size * 20))
        consumed = 0
        consumed_lock = threading.Lock()
        producer_errors: List[Exception] = []
        producer_errors_lock = threading.Lock()

        producer_threads = min(4, max(1, num_objects // max(1, batch_size * 10)))
        if verbose:
            print(
                f"Fixed-size mode: {producer_threads} producers, 1 consumer; batch_size={batch_size}, concurrent_requests={concurrent_requests}"
            )

        ranges: List[Tuple[int, int]] = []
        base = num_objects // producer_threads
        remainder = num_objects % producer_threads
        start_idx = 0
        for i in range(producer_threads):
            end_idx = start_idx + base + (1 if i < remainder else 0)
            if end_idx > start_idx:
                ranges.append((start_idx, end_idx))
            start_idx = end_idx

        def producer(lo: int, hi: int) -> None:
            try:
                for i in range(lo, hi):
                    seed = (base_seed + i) if base_seed is not None else None
                    item = self.__generate_single_object(is_update=False, seed=seed)
                    q.put(item)
            except Exception as e:
                with producer_errors_lock:
                    producer_errors.append(e)
                if verbose:
                    click.echo(
                        f"Error in producer thread (range {lo}-{hi}): {e}",
                        err=True,
                    )
            finally:
                # Always signal completion to the consumer, even on error.
                try:
                    q.put(None)
                except Exception:
                    # Best-effort; if the queue is unavailable, just ignore.
                    pass

        def consumer_fixed() -> None:
            nonlocal consumed
            start_time = time.time()
            last_log = start_time
            sentinels_received = 0
            with collection.batch.fixed_size(
                batch_size=batch_size, concurrent_requests=max(1, concurrent_requests)
            ) as batch:
                while True:
                    try:
                        item = q.get(timeout=0.25)
                    except Empty:
                        continue
                    if item is None:
                        sentinels_received += 1
                        if sentinels_received >= len(ranges):
                            break
                        continue
                    vec = build_vector()
                    if vec is None:
                        batch.add_object(properties=item, uuid=uuid)
                    else:
                        batch.add_object(properties=item, uuid=uuid, vector=vec)
                    with consumed_lock:
                        consumed += 1
                    if verbose and time.time() - last_log >= 2.0:
                        elapsed = time.time() - start_time
                        with consumed_lock:
                            current_consumed = consumed
                        qps = current_consumed / elapsed if elapsed > 0 else 0
                        print(
                            f"Submitted {current_consumed}/{num_objects} (~{qps:.0f} obj/s), queue={q.qsize()}"
                        )
                        last_log = time.time()

            if getattr(collection.batch, "failed_objects", None):
                failed_objects.extend(collection.batch.failed_objects)
                error_tracker.add_failed_objects(collection.batch.failed_objects)  # NEW

        prod_threads = [
            threading.Thread(target=producer, args=(lo, hi), daemon=True)
            for idx, (lo, hi) in enumerate(ranges)
        ]
        for t in prod_threads:
            t.start()
        cons_thread = threading.Thread(target=consumer_fixed, daemon=True)
        cons_thread.start()
        for t in prod_threads:
            t.join()
        cons_thread.join()

        # Report any producer errors that occurred
        if producer_errors:
            error_msg = f"Producer errors occurred: {len(producer_errors)} producer thread(s) encountered exceptions"
            if verbose:
                for i, err in enumerate(producer_errors, 1):
                    click.echo(f"  Producer error {i}: {err}", err=True)
            else:
                click.echo(f"{error_msg}. Use --verbose for details.", err=True)
            # Add to error tracker for consistency
            for err in producer_errors:
                error_tracker.total += 1
                error_tracker.examples.append((None, str(err)))

        return consumed, failed_objects, error_tracker

    def __import_json(
        self,
        collection: Collection,
        file_name: str,
        cl: wvc.ConsistencyLevel,
        num_objects: Optional[int] = None,
        json_output: bool = False,
    ) -> int:
        counter = 0

        properties: List[wvc.Property] = collection.config.get().properties

        try:
            with (
                resources.files("weaviate_cli.datasets")
                .joinpath(file_name)
                .open("r") as f
            ):
                data = json.load(f)

                cl_collection: Collection = collection.with_consistency_level(cl)
                with cl_collection.batch.dynamic() as batch:
                    for obj in data[:num_objects] if num_objects else data:
                        added_obj = {}
                        for prop in properties:
                            prop_name = PROPERTY_NAME_MAPPING.get(prop.name, prop.name)
                            if prop_name in obj and obj[prop_name] != "":
                                added_obj[prop.name] = self.__convert_property_value(
                                    obj[prop_name], prop.data_type
                                )
                        batch.add_object(properties=added_obj)
                        counter += 1

                if cl_collection.batch.failed_objects:
                    for failed_object in cl_collection.batch.failed_objects:
                        print(
                            f"Failed to add object with UUID {failed_object.original_uuid}: "
                            f"{failed_object.message}"
                        )
                    return -1

                expected: int = len(data[:num_objects]) if num_objects else len(data)
                assert (
                    counter == expected
                ), f"Expected {expected} objects, but added {counter} objects."

        except json.JSONDecodeError as e:
            print(f"Error decoding JSON file: {str(e)}")
            return -1
        except FileNotFoundError as e:
            print(f"Dataset file not found: {str(e)}")
            return -1
        except Exception as e:
            print(f"Unexpected error loading data file: {str(e)}")
            return -1

        if not json_output:
            print(f"Finished processing {counter} objects.")
        return counter

    def __convert_property_value(self, value: Any, data_type: wvc.DataType) -> Any:
        if data_type == wvc.DataType.NUMBER:
            return float(value)
        elif data_type == wvc.DataType.DATE:
            date = datetime.strptime(value, "%Y-%m-%d")
            return date.strftime("%Y-%m-%dT%H:%M:%SZ")
        return value

    def __generate_single_object(
        self, is_update: bool = False, seed: Optional[int] = None
    ) -> Dict:
        """Method to generate a single object for non-parallel use cases"""
        return generate_movie_object(is_update, seed)

    def __ingest_data(
        self,
        collection: Collection,
        num_objects: int,
        cl: wvc.ConsistencyLevel,
        randomize: bool,
        skip_seed: bool,
        vector_dimensions: Optional[int] = 1536,
        uuid: Optional[str] = None,
        verbose: bool = False,
        multi_vector: bool = False,
        dynamic_batch: bool = False,
        batch_size: int = 1000,
        concurrent_requests: int = MAX_WORKERS,
        json_output: bool = False,
    ) -> Collection:
        if randomize:
            if not json_output:
                click.echo(f"Generating and ingesting {num_objects} objects")
            start_time = time.time()

            # Determine vector dimensions based on vectorizer
            config = collection.config.get()

            def get_named_vectorizer(name: str) -> Optional[str]:
                vectorizer_config = getattr(
                    config.vector_config[name], "vectorizer", None
                )
                return (
                    getattr(vectorizer_config, "vectorizer", None)
                    if vectorizer_config is not None
                    else None
                )

            if not config.vectorizer and config.vector_config:
                all_named_vectors = list(config.vector_config.keys())
                # Skip vectors whose index was dropped (vectorIndexType "none"): the
                # server rejects any object carrying a vector that targets a dropped
                # index, which would fail every batch.
                named_vectors = [
                    name
                    for name in all_named_vectors
                    if not vector_index_dropped(
                        config.vector_config[name].vector_index_config
                    )
                ]
                named_vectorizers = {
                    name: get_named_vectorizer(name) for name in named_vectors
                }
                explicit_manual_named_vectors = [
                    name
                    for name, named_vectorizer in named_vectorizers.items()
                    if named_vectorizer == "none"
                ]
                explicit_auto_vectorized_named_vectors = [
                    name
                    for name, named_vectorizer in named_vectorizers.items()
                    if named_vectorizer not in (None, "none")
                ]
                dropped_vectors = [
                    name for name in all_named_vectors if name not in named_vectors
                ]
                if dropped_vectors and not json_output:
                    click.echo(
                        f"Note: skipping dropped vector index(es) "
                        f"{', '.join(dropped_vectors)} (vectorIndexType 'none'); "
                        "generated objects will not carry these vectors."
                    )
                vectorizer = (
                    named_vectorizers[explicit_auto_vectorized_named_vectors[0]]
                    if explicit_auto_vectorized_named_vectors
                    else "none"
                )
                named_vectors = (
                    explicit_manual_named_vectors
                    if explicit_auto_vectorized_named_vectors
                    else [
                        name
                        for name in named_vectors
                        if named_vectorizers[name] in (None, "none")
                    ]
                )
            elif config.vectorizer:
                vectorizer = config.vectorizer
                named_vectors = None
            else:
                # Neither a vectorizer nor a vector config: every vector was removed
                # (e.g. all named vector indexes dropped and cleaned up).
                if not json_output:
                    click.echo(
                        f"Note: collection '{collection.name}' has no vectors "
                        "configured; generated objects will not carry vectors."
                    )
                vectorizer = "none"
                named_vectors = []

            # The server rejects a multi-vector sent to a regular index, so under
            # --multi_vector only vectors with a multi-vector index get one.
            multi_vector_names = (
                {
                    name
                    for name in named_vectors
                    if getattr(
                        config.vector_config[name].vector_index_config,
                        "multi_vector",
                        None,
                    )
                    is not None
                }
                if multi_vector and named_vectors
                else None
            )

            cl_collection = collection.with_consistency_level(cl)

            # Single consumer that feeds the batcher; batcher does its own HTTP parallelism
            counter, failed_objects, error_tracker = self.__producer_consumer_ingest(
                collection=cl_collection,
                num_objects=num_objects,
                vectorizer=vectorizer,
                vector_dimensions=vector_dimensions or 1536,
                client_side_named_vectors=named_vectors,
                uuid=uuid,
                dynamic_batch=dynamic_batch,
                batch_size=batch_size,
                concurrent_requests=concurrent_requests,
                multi_vector=multi_vector,
                skip_seed=skip_seed,
                verbose=verbose,
                multi_vector_names=multi_vector_names,
            )

            # New compact failure summary (replaces old block)
            if error_tracker.total > 0:
                print(f"Encountered {error_tracker.total} total errors.")
                print("Showing up to 10 unique error examples:")
                for idx, (orig_uuid, msg) in enumerate(error_tracker.examples, start=1):
                    uuid_str = f"{orig_uuid}" if orig_uuid else "N/A"
                    print(f"{idx:2d}. UUID {uuid_str}: {msg}")

            total_elapsed = time.time() - start_time
            if not json_output:
                print(
                    f"Inserted {counter} objects into class '{collection.name}'"
                    + (
                        f" in {total_elapsed:.2f} seconds ({counter / total_elapsed:.1f} objects/second)"
                        if verbose
                        else ""
                    )
                )
            return cl_collection
        else:
            if not json_output:
                click.echo(f"Importing {num_objects} objects from Movies dataset")
            num_objects_inserted = self.__import_json(
                collection, "movies.json", cl, num_objects, json_output=json_output
            )
            if not json_output:
                print(
                    f"Inserted {num_objects_inserted} objects into class '{collection.name}'"
                )
            return collection

    def _resolve_tenants_for_ingestion(
        self,
        col: Collection,
        mt_enabled: bool,
        auto_tenant_creation_enabled: bool,
        tenant_suffix: str,
        auto_tenants: int,
        tenants_list: Optional[List[str]],
    ) -> List[str]:
        """
        Resolve which tenants to ingest data into based on collection config and user options.

        Cases handled:
        1. Non-MT collection: no tenant options allowed, returns ["None"] sentinel
        2. MT collection with --auto_tenants N: generates N tenant names (requires auto_tenant_creation)
        3. MT collection with --tenants: uses provided list (tenants auto-created if enabled, else must exist)
        4. MT collection with neither: uses existing tenants matching suffix (error if none and no auto-creation)
        """
        # Case 1: Non-multi-tenant collection
        if not mt_enabled:
            if tenants_list is not None or auto_tenants > 0:
                raise Exception(
                    f"Collection '{col.name}' does not have multi-tenancy enabled. "
                    "Adding data to tenants is not possible."
                )
            return ["None"]  # Sentinel for non-MT ingestion

        # Multi-tenant collection from here on
        # Case 2: Auto-generate N tenants
        if auto_tenants > 0:
            if not auto_tenant_creation_enabled:
                raise Exception(
                    f"Auto tenant creation is not enabled for class '{col.name}'. "
                    "Please enable it using <update class> command"
                )
            # Find existing tenants matching the suffix pattern and highest index
            existing_tenants = col.tenants.get()
            existing_matching = []
            highest_index = -1

            for tenant_name in existing_tenants.keys():
                if tenant_name.startswith(f"{tenant_suffix}-"):
                    existing_matching.append(tenant_name)
                    try:
                        index = int(tenant_name[len(f"{tenant_suffix}-") :])
                        highest_index = max(highest_index, index)
                    except ValueError:
                        # Tenant matches prefix but doesn't follow numeric pattern - skip indexing
                        continue

            if len(existing_matching) >= auto_tenants:
                return existing_matching[:auto_tenants]

            # Generate additional tenant names starting from highest_index + 1
            num_to_generate = auto_tenants - len(existing_matching)
            start_index = highest_index + 1
            additional = [
                f"{tenant_suffix}-{i}"
                for i in range(start_index, start_index + num_to_generate)
            ]
            return existing_matching + additional

        # Case 3: Explicit tenant list provided
        if tenants_list is not None:
            return tenants_list

        # Case 4: No tenant options - use existing tenants matching suffix
        existing_tenants = [
            name
            for name in col.tenants.get().keys()
            if name.startswith(f"{tenant_suffix}-")
        ]
        if not existing_tenants and not auto_tenant_creation_enabled:
            raise Exception(
                f"No tenants present in class '{col.name}' with suffix '{tenant_suffix}'. "
                "Please create tenants using <create tenants> command or provide tenants using --tenants"
            )
        return existing_tenants

    def create_data(
        self,
        collection: Optional[str] = CreateDataDefaults.collection,
        limit: int = CreateDataDefaults.limit,
        consistency_level: str = CreateDataDefaults.consistency_level,
        randomize: bool = CreateDataDefaults.randomize,
        skip_seed: bool = CreateDataDefaults.skip_seed,
        tenant_suffix: str = CreateTenantsDefaults.tenant_suffix,
        auto_tenants: int = CreateDataDefaults.auto_tenants,
        tenants_list: Optional[List[str]] = None,
        vector_dimensions: Optional[int] = CreateDataDefaults.vector_dimensions,
        uuid: Optional[str] = None,
        wait_for_indexing: bool = CreateDataDefaults.wait_for_indexing,
        verbose: bool = CreateDataDefaults.verbose,
        multi_vector: bool = CreateDataDefaults.multi_vector,
        dynamic_batch: bool = CreateDataDefaults.dynamic_batch,
        batch_size: int = CreateDataDefaults.batch_size,
        concurrent_requests: int = MAX_WORKERS,
        parallel_workers: int = CreateDataDefaults.parallel_workers,
        json_output: bool = False,
    ) -> Collection:

        if not self.client.collections.exists(collection):
            alias_list = self.client.alias.list_all()
            if collection not in alias_list.keys():
                raise Exception(
                    f"Class '{collection}' does not exist in Weaviate. Create first using <create class> command"
                )

        col: Collection = self.client.collections.get(collection)
        mt_config = col.config.get().multi_tenancy_config
        mt_enabled = mt_config.enabled
        auto_tenant_creation_enabled = mt_config.auto_tenant_creation
        auto_tenants_activated_enabled = mt_config.auto_tenant_activation

        # Validate mutual exclusivity of tenant options
        if auto_tenants > 0 and tenants_list is not None:
            raise Exception(
                "Cannot use --tenants and --auto_tenants together. Please provide only one."
            )

        # Determine tenants based on multi-tenancy configuration
        tenants = self._resolve_tenants_for_ingestion(
            col=col,
            mt_enabled=mt_enabled,
            auto_tenant_creation_enabled=auto_tenant_creation_enabled,
            tenant_suffix=tenant_suffix,
            auto_tenants=auto_tenants,
            tenants_list=tenants_list,
        )

        cl_map = {
            "quorum": wvc.ConsistencyLevel.QUORUM,
            "all": wvc.ConsistencyLevel.ALL,
            "one": wvc.ConsistencyLevel.ONE,
        }

        if not json_output:
            click.echo(f"Preparing to insert {limit} objects into class '{col.name}'")
        total_inserted = 0

        # Clamp actual thread count to the number of tenants (no point creating
        # more threads than tasks) and to concurrent_requests (so the max(1,…)
        # floor can't push total in-flight above the budget when
        # parallel_workers > concurrent_requests).
        actual_workers = min(parallel_workers, len(tenants), concurrent_requests)
        effective_concurrent = (
            max(1, concurrent_requests // actual_workers)
            if actual_workers > 1
            else concurrent_requests
        )

        _parallel_mode = actual_workers > 1
        _output_lock = threading.Lock()

        def _ingest_one_tenant(tenant: str):
            """Ingest data for a single tenant; returns (inserted_count, collection)."""
            if tenant == "None":
                _initial = len(col)
                _coll = self.__ingest_data(
                    collection=col,
                    num_objects=limit,
                    cl=cl_map[consistency_level],
                    randomize=randomize,
                    skip_seed=skip_seed,
                    vector_dimensions=vector_dimensions,
                    uuid=uuid,
                    verbose=verbose,
                    multi_vector=multi_vector,
                    dynamic_batch=dynamic_batch,
                    batch_size=batch_size,
                    concurrent_requests=effective_concurrent,
                    json_output=json_output,
                )
                _after = len(col)
            else:
                if not auto_tenant_creation_enabled and not col.tenants.exists(tenant):
                    raise Exception(
                        f"Tenant '{tenant}' does not exist. Please create it using <create tenants> command"
                    )
                if (
                    not auto_tenants_activated_enabled
                    and col.tenants.exists(tenant)
                    and col.tenants.get_by_name(tenant).activity_status
                    != TenantActivityStatus.ACTIVE
                ):
                    raise Exception(
                        f"Tenant '{tenant}' is not active. Please activate it using <update tenants> command"
                    )
                if auto_tenant_creation_enabled and not col.tenants.exists(tenant):
                    _initial = 0
                else:
                    _initial = len(col.with_tenant(tenant))
                if not json_output and not _parallel_mode:
                    click.echo(f"Processing objects for tenant '{tenant}'")
                _coll = self.__ingest_data(
                    collection=col.with_tenant(tenant),
                    num_objects=limit,
                    cl=cl_map[consistency_level],
                    randomize=randomize,
                    skip_seed=skip_seed,
                    vector_dimensions=vector_dimensions,
                    uuid=uuid,
                    verbose=verbose,
                    multi_vector=multi_vector,
                    dynamic_batch=dynamic_batch,
                    batch_size=batch_size,
                    concurrent_requests=effective_concurrent,
                    json_output=json_output,
                )
                _after = len(col.with_tenant(tenant))
            if wait_for_indexing:
                _coll.batch.wait_for_vector_indexing()
            _inserted = _after - _initial
            if _inserted != limit:
                with _output_lock:
                    click.echo(
                        f"Error occurred while ingesting data for tenant '{tenant}'. "
                        f"Expected number of objects inserted: {limit}. "
                        f"Actual number of objects inserted: {_inserted}. "
                        f"Double check with weaviate-cli get collection"
                    )
            return _inserted, _coll

        collection = col
        if _parallel_mode:
            _lock = threading.Lock()
            _errors: List[str] = []
            with ThreadPoolExecutor(max_workers=actual_workers) as executor:
                future_to_tenant = {
                    executor.submit(_ingest_one_tenant, t): t for t in tenants
                }
                for future in as_completed(future_to_tenant):
                    t = future_to_tenant[future]
                    try:
                        inserted, _coll = future.result()
                        with _lock:
                            total_inserted += inserted
                            collection = _coll
                    except Exception as exc:
                        _errors.append(f"Tenant '{t}': {exc}")
            if _errors:
                raise Exception(
                    "Errors during parallel data ingestion:\n" + "\n".join(_errors)
                )
        else:
            for tenant in tenants:
                inserted, collection = _ingest_one_tenant(tenant)
                total_inserted += inserted

        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "collection": col.name,
                        "objects_inserted": total_inserted,
                    },
                    indent=2,
                )
            )
        return collection

    def __update_data(
        self,
        collection: Collection,
        num_objects: int,
        cl: wvc.ConsistencyLevel,
        randomize: bool,
        skip_seed: bool,
        verbose: bool = False,
        json_output: bool = False,
    ) -> int:
        """Update objects in the collection, either with random data or incremental changes."""

        if not skip_seed:
            random.seed(42)

        start_time = time.time()
        cl_collection = collection.with_consistency_level(cl)
        total_updated = 0

        collection_size = len(collection)
        if verbose:
            print(f"Collection '{collection.name}' contains {collection_size} objects")

        use_random_offsets = num_objects < collection_size

        if use_random_offsets and verbose:
            print(
                f"Updating a random subset of {num_objects} objects from a total of {collection_size}"
            )

        random_offset = None
        if use_random_offsets:
            max_start_offset = (
                collection_size - num_objects
                if (collection_size - num_objects) < QUERY_MAXIMUM_RESULTS
                else QUERY_MAXIMUM_RESULTS
            )
            if max_start_offset < 0:
                num_objects = collection_size
                random_offset = 0
            else:
                random_offset = random.randint(0, max_start_offset)
            if verbose:
                print(f"Using random offset {random_offset} for update operation")

        iterations = math.ceil(num_objects / MAX_OBJECTS_PER_BATCH)

        vector_dimensions = 1536
        object_with_vector = collection.query.fetch_objects(
            limit=1, include_vector=True
        )
        if len(object_with_vector.objects) > 0:
            vec = object_with_vector.objects[0].vector
            if isinstance(vec, dict):
                first_vec = next(iter(vec.values()), None)
                if first_vec is not None:
                    vector_dimensions = (
                        len(first_vec)
                        if isinstance(first_vec, list)
                        else len(first_vec[0])
                    )
            elif vec is not None:
                vector_dimensions = len(vec)

        for i in range(iterations):
            batch_size = min(MAX_OBJECTS_PER_BATCH, num_objects - total_updated)
            if batch_size <= 0:
                break

            if use_random_offsets:
                offset = random_offset + (i * MAX_OBJECTS_PER_BATCH)
                if verbose:
                    print(
                        f"Fetching batch {i + 1}/{iterations} ({batch_size} objects, offset: {offset})"
                    )
            else:
                offset = i * batch_size
                if verbose:
                    print(
                        f"Fetching batch {i + 1}/{iterations} ({batch_size} objects, offset: {offset})"
                    )

            res = collection.query.fetch_objects(limit=batch_size, offset=offset)
            data_objects = res.objects

            if not data_objects:
                if total_updated == 0:
                    print(
                        f"No objects found in class '{collection.name}'. Insert objects first using <create data> command"
                    )
                    return -1
                else:
                    print(
                        f"No more objects found in class '{collection.name}' after updating {total_updated} objects."
                    )
                    break

            batch_count = len(data_objects)

            if randomize:
                if i == 0 and verbose:
                    print(f"Updating objects with random data...")

                random_objects = [
                    self.__generate_single_object(is_update=True)
                    for _ in range(batch_count)
                ]

                for j, (obj, updated_props) in enumerate(
                    zip(data_objects, random_objects)
                ):
                    random_vector = np.random.rand(vector_dimensions).tolist()

                    cl_collection.data.replace(
                        uuid=obj.uuid,
                        properties=updated_props,
                        vector=random_vector,
                    )
                    total_updated += 1

                    if verbose and (j + 1) % max(1, batch_count // 5) == 0:
                        batch_progress = (j + 1) / batch_count * 100
                        total_progress = total_updated / num_objects * 100
                        elapsed = time.time() - start_time
                        rate = total_updated / elapsed if elapsed > 0 else 0
                        print(
                            f"Batch progress: {batch_progress:.1f}%, Overall: {total_progress:.1f}% ({total_updated}/{num_objects}), speed: {rate:.1f} objects/second"
                        )
            else:
                if i == 0 and verbose:
                    print(f"Updating objects with incremental changes...")

                for j, obj in enumerate(data_objects):
                    for property, value in obj.properties.items():
                        if isinstance(value, str):
                            obj.properties[property] = "updated-" + value
                        elif isinstance(value, int):
                            obj.properties[property] += 1
                        elif isinstance(value, float):
                            obj.properties[property] += 1.0
                        elif isinstance(value, datetime):
                            obj.properties[property] = value + timedelta(days=1)
                        elif isinstance(value, bytes):
                            obj.properties[property] = value << 1

                    cl_collection.data.update(
                        uuid=obj.uuid,
                        properties=obj.properties,
                    )
                    total_updated += 1

                    if verbose and (j + 1) % max(1, batch_count // 5) == 0:
                        batch_progress = (j + 1) / batch_count * 100
                        total_progress = total_updated / num_objects * 100
                        elapsed = time.time() - start_time
                        rate = total_updated / elapsed if elapsed > 0 else 0
                        print(
                            f"Batch progress: {batch_progress:.1f}%, Overall: {total_progress:.1f}% ({total_updated}/{num_objects}), speed: {rate:.1f} objects/second"
                        )

            if not use_random_offsets and batch_count < batch_size:
                break

        if total_updated < num_objects and not json_output:
            print(
                f"Warning: Only found {total_updated} objects to update, less than the requested {num_objects}"
            )

        total_elapsed = time.time() - start_time
        if not json_output:
            print(
                f"Updated {total_updated} objects in class '{collection.name}'"
                + (
                    f" in {total_elapsed:.2f} seconds ({total_updated / total_elapsed:.1f} objects/second)"
                    if verbose
                    else ""
                )
            )

        return total_updated

    def update_data(
        self,
        collection: str = UpdateDataDefaults.collection,
        limit: int = UpdateDataDefaults.limit,
        consistency_level: str = UpdateDataDefaults.consistency_level,
        randomize: bool = UpdateDataDefaults.randomize,
        skip_seed: bool = UpdateDataDefaults.skip_seed,
        verbose: bool = UpdateDataDefaults.verbose,
        parallel_workers: int = UpdateDataDefaults.parallel_workers,
        json_output: bool = False,
    ) -> None:

        if not self.client.collections.exists(collection):
            alias_list = self.client.alias.list_all()
            if collection not in alias_list.keys():
                raise Exception(
                    f"Class '{collection}' does not exist in Weaviate. Create first using ./create_class.py"
                )

        col: Collection = self.client.collections.get(collection)
        try:
            tenants = [key for key in col.tenants.get().keys()]
        except Exception as e:
            if "multi-tenancy is not enabled" in str(e):
                if not json_output:
                    click.echo(
                        f"Collection '{col.name}' does not have multi-tenancy enabled. Skipping tenant information collection."
                    )
                tenants = ["None"]

        cl_map = {
            "quorum": wvc.ConsistencyLevel.QUORUM,
            "all": wvc.ConsistencyLevel.ALL,
            "one": wvc.ConsistencyLevel.ONE,
        }

        if not json_output:
            click.echo(f"Preparing to update {limit} objects into class '{col.name}'")
        total_updated = 0

        def _update_one_tenant(tenant: str) -> int:
            if tenant == "None":
                return self.__update_data(
                    col,
                    limit,
                    cl_map[consistency_level],
                    randomize,
                    skip_seed,
                    verbose,
                    json_output=json_output,
                )
            if not json_output and parallel_workers <= 1:
                click.echo(f"Processing tenant '{tenant}'")
            return self.__update_data(
                col.with_tenant(tenant),
                limit,
                cl_map[consistency_level],
                randomize,
                skip_seed,
                verbose,
                json_output=json_output,
            )

        if len(tenants) > 1 and parallel_workers > 1:
            actual_workers = min(parallel_workers, len(tenants))
            _lock = threading.Lock()
            _errors: List[str] = []
            with ThreadPoolExecutor(max_workers=actual_workers) as executor:
                future_to_tenant = {
                    executor.submit(_update_one_tenant, t): t for t in tenants
                }
                for future in as_completed(future_to_tenant):
                    t = future_to_tenant[future]
                    try:
                        ret = future.result()
                        if ret == -1:
                            _errors.append(
                                f"Failed to update objects in class '{col.name}' for tenant '{t}'"
                            )
                        else:
                            with _lock:
                                total_updated += ret
                    except Exception as exc:
                        _errors.append(f"Tenant '{t}': {exc}")
            if _errors:
                raise Exception(
                    "Errors during parallel data update:\n" + "\n".join(_errors)
                )
        else:
            _errors: List[str] = []
            for tenant in tenants:
                ret = _update_one_tenant(tenant)
                if ret == -1:
                    _errors.append(
                        f"Failed to update objects in class '{col.name}' for tenant '{tenant}'"
                    )
                else:
                    total_updated += ret
            if _errors:
                raise Exception(
                    "Errors during sequential data update:\n" + "\n".join(_errors)
                )

        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "collection": col.name,
                        "objects_updated": total_updated,
                    },
                    indent=2,
                )
            )

    def __delete_data(
        self,
        collection: Collection,
        num_objects: int,
        cl: wvc.ConsistencyLevel,
        uuid: Optional[str] = None,
        verbose: bool = False,
        json_output: bool = False,
    ) -> int:

        if uuid:
            start_time = time.time()
            deleted = collection.with_consistency_level(cl).data.delete_by_id(uuid=uuid)
            elapsed = time.time() - start_time
            if not deleted:
                raise Exception(
                    f"Object '{uuid}' not found in class '{collection.name}'."
                )
            if not json_output:
                print(
                    f"Object deleted: {uuid} from class '{collection.name}'"
                    + (f" in {elapsed:.2f} seconds" if verbose else "")
                )
            return 1

        start_time = time.time()
        iterations = math.ceil(num_objects / MAX_OBJECTS_PER_BATCH)
        deleted_objects = 0

        if verbose:
            print(
                f"Preparing to delete up to {num_objects} objects from class '{collection.name}'"
            )

        for i in range(iterations):
            batch_size = min(MAX_OBJECTS_PER_BATCH, num_objects - deleted_objects)
            if batch_size <= 0:
                break

            if verbose:
                print(f"Fetching batch {i + 1}/{iterations} ({batch_size} objects)")

            res = collection.query.fetch_objects(limit=batch_size)
            if len(res.objects) == 0:
                print(
                    f"No objects found in class '{collection.name}'. Insert objects first using <create data> command"
                )
                return deleted_objects

            ids = [o.uuid for o in res.objects]
            batch_start = time.time()
            collection.with_consistency_level(cl).data.delete_many(
                where=Filter.by_id().contains_any(ids)
            )
            batch_elapsed = time.time() - batch_start

            deleted_objects += len(ids)

            if verbose:
                progress = min(100, (deleted_objects / num_objects) * 100)
                elapsed = time.time() - start_time
                rate = deleted_objects / elapsed if elapsed > 0 else 0
                print(
                    f"Progress: {progress:.1f}% ({deleted_objects}/{num_objects}), "
                    + f"batch of {len(ids)} deleted in {batch_elapsed:.2f}s (rate: {rate:.1f} objects/second)"
                )

            if len(ids) < batch_size:
                break

        total_elapsed = time.time() - start_time
        if not json_output:
            print(
                f"Deleted {deleted_objects} objects from class '{collection.name}'"
                + (
                    f" in {total_elapsed:.2f} seconds ({deleted_objects / total_elapsed:.1f} objects/second)"
                    if verbose
                    else ""
                )
            )
        return deleted_objects

    def delete_data(
        self,
        collection: str = DeleteDataDefaults.collection,
        limit: int = DeleteDataDefaults.limit,
        consistency_level: str = DeleteDataDefaults.consistency_level,
        tenants_list: Optional[List[str]] = None,
        uuid: Optional[str] = DeleteDataDefaults.uuid,
        verbose: bool = DeleteDataDefaults.verbose,
        parallel_workers: int = DeleteDataDefaults.parallel_workers,
        json_output: bool = False,
    ) -> None:

        if not self.client.collections.exists(collection):
            alias_list = self.client.alias.list_all()
            if collection not in alias_list.keys():
                raise Exception(
                    f"Class '{collection}' does not exist in Weaviate. Create first using <create class> command."
                )

        col: Collection = self.client.collections.get(collection)
        mt_enabled = col.config.get().multi_tenancy_config.enabled
        if mt_enabled:
            existing_tenants = [key for key in col.tenants.get().keys()]
        else:
            existing_tenants = ["None"]

        cl_map = {
            "quorum": wvc.ConsistencyLevel.QUORUM,
            "all": wvc.ConsistencyLevel.ALL,
            "one": wvc.ConsistencyLevel.ONE,
        }

        tenants = tenants_list if tenants_list is not None else existing_tenants

        total_deleted = 0

        def _delete_one_tenant(tenant: str) -> int:
            if tenant == "None":
                return self.__delete_data(
                    col, limit, cl_map[consistency_level], uuid, verbose, json_output
                )
            if not json_output and parallel_workers <= 1:
                click.echo(f"Processing tenant '{tenant}'")
            return self.__delete_data(
                col.with_tenant(tenant),
                limit,
                cl_map[consistency_level],
                uuid,
                verbose,
                json_output,
            )

        if len(tenants) > 1 and parallel_workers > 1:
            actual_workers = min(parallel_workers, len(tenants))
            _lock = threading.Lock()
            _errors: List[str] = []
            with ThreadPoolExecutor(max_workers=actual_workers) as executor:
                future_to_tenant = {
                    executor.submit(_delete_one_tenant, t): t for t in tenants
                }
                for future in as_completed(future_to_tenant):
                    t = future_to_tenant[future]
                    try:
                        with _lock:
                            total_deleted += future.result()
                    except Exception as exc:
                        _errors.append(f"Tenant '{t}': {exc}")
            if _errors:
                raise Exception(
                    "Errors during parallel data deletion:\n" + "\n".join(_errors)
                )
        else:
            for tenant in tenants:
                total_deleted += _delete_one_tenant(tenant)

        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "collection": col.name,
                        "objects_deleted": total_deleted,
                    },
                    indent=2,
                )
            )

    def __query_data(
        self,
        collection: Collection,
        num_objects: int,
        cl: wvc.ConsistencyLevel,
        search_type: str,
        query: str,
        properties: str,
        target_vector: Optional[str] = None,
        json_output: bool = False,
    ) -> None:

        start_time = datetime.now()
        response = None
        if search_type == "fetch":
            response = collection.with_consistency_level(cl).query.fetch_objects(
                limit=num_objects
            )
        elif search_type == "vector":
            response = collection.with_consistency_level(cl).query.near_text(
                query=query,
                return_metadata=MetadataQuery(distance=True, certainty=True),
                limit=num_objects,
                target_vector=target_vector,
            )
        elif search_type == "keyword":
            response = collection.with_consistency_level(cl).query.bm25(
                query=query,
                return_metadata=MetadataQuery(score=True, explain_score=True),
                limit=num_objects,
            )
        elif search_type == "hybrid":
            response = collection.with_consistency_level(cl).query.hybrid(
                query=query,
                return_metadata=MetadataQuery(score=True),
                limit=num_objects,
                target_vector=target_vector,
            )
        elif search_type == "uuid":
            num_objects = 1
            response = collection.with_consistency_level(cl).query.fetch_object_by_id(
                uuid=query
            )
        else:
            click.echo(
                f"Invalid search type: {search_type}. Please choose from 'fetch', 'vector', 'keyword', or 'hybrid'."
            )
            return -1

        if response is not None:
            properties_list = [prop.strip() for prop in properties.split(",")]
            pp_objects(response, properties_list, json_output=json_output)
        else:
            click.echo("No objects found")
            return -1
        end_time = datetime.now()
        latency = end_time - start_time

        print(
            f"Queried {num_objects} objects using {search_type} search into class '{collection.name}' in {latency.total_seconds()} s"
        )
        return num_objects

    def query_data(
        self,
        collection: str = QueryDataDefaults.collection,
        search_type: str = QueryDataDefaults.search_type,
        query: str = QueryDataDefaults.query,
        consistency_level: str = QueryDataDefaults.consistency_level,
        limit: int = QueryDataDefaults.limit,
        properties: str = QueryDataDefaults.properties,
        tenants: Optional[str] = QueryDataDefaults.tenants,
        target_vector: Optional[str] = QueryDataDefaults.target_vector,
        json_output: bool = False,
    ) -> None:

        if not self.client.collections.exists(collection):
            alias_list = self.client.alias.list_all()
            if collection not in alias_list.keys():
                raise Exception(
                    f"Class '{collection}' does not exist in Weaviate. Create first using <create class> command."
                )

        col: Collection = self.client.collections.get(collection)
        mt_enabled = col.config.get().multi_tenancy_config.enabled
        if mt_enabled:
            if tenants is not None:
                tenants_with_status = col.tenants.get_by_names(
                    [t.strip() for t in tenants.split(",") if t.strip()]
                )
                if col.config.get().multi_tenancy_config.auto_tenant_activation:
                    # When auto_tenant_activation is enabled, Weaviate is expected to automatically
                    # activate tenants on query. We therefore include all tenants here regardless
                    # of their current activity status. If the server is configured not to auto-
                    # activate tenants, querying an inactive tenant may fail.
                    existing_tenants = [tenant for tenant in tenants_with_status.keys()]
                else:
                    existing_tenants = [
                        tenant
                        for tenant, status in tenants_with_status.items()
                        if status.activity_status == TenantActivityStatus.ACTIVE
                    ]
            else:
                tenants_with_status = col.tenants.get()
                if col.config.get().multi_tenancy_config.auto_tenant_activation:
                    # See comment above: when auto_tenant_activation is enabled, include all tenants.
                    existing_tenants = [tenant for tenant in tenants_with_status.keys()]
                else:
                    existing_tenants = [
                        tenant
                        for tenant, status in tenants_with_status.items()
                        if status.activity_status == TenantActivityStatus.ACTIVE
                    ]
        else:
            if tenants is not None:
                raise Exception(
                    f"Collection '{col.name}' does not have multi-tenancy enabled. Querying tenants is not possible."
                )
            existing_tenants = ["None"]

        cl_map = {
            "quorum": wvc.ConsistencyLevel.QUORUM,
            "all": wvc.ConsistencyLevel.ALL,
            "one": wvc.ConsistencyLevel.ONE,
        }

        for tenant in existing_tenants:
            if tenant == "None":
                ret = self.__query_data(
                    col,
                    limit,
                    cl_map[consistency_level],
                    search_type,
                    query,
                    properties,
                    target_vector,
                    json_output=json_output,
                )
            else:
                if not json_output:
                    print(f"Querying tenant '{tenant}'")
                ret = self.__query_data(
                    col.with_tenant(tenant),
                    limit,
                    cl_map[consistency_level],
                    search_type,
                    query,
                    properties,
                    target_vector,
                    json_output=json_output,
                )
            if ret == -1:
                raise Exception(
                    f"Failed to query objects in class '{col.name}' for tenant '{tenant}'"
                )
