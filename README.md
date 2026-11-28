# albums-webflux

Spring Boot 3.3 / WebFlux / R2DBC / PostgreSQL / Gradle, Java 17+.

## Run

```bash
docker compose up -d          # PostgreSQL on localhost:5432 (db/user/password: albums)
gradle wrapper                # once, if there is no ./gradlew yet (needs Gradle 8.x installed)
./gradlew bootRun             # or open the folder in IntelliJ and run AlbumsApplication
./gradlew test                # unit tests, no database needed
```

`schema.sql` is applied on startup, then the ETL imports the 100 albums from jsonplaceholder (idempotent, safe to restart).

## API

```bash
# search by name (case-insensitive "contains"); without q returns everything
curl 'http://localhost:8080/api/v1/album?q=quidem'

# create an album (optional ?userId=)
curl -X POST 'http://localhost:8080/api/v1/album/My%20new%20album'      # 201 + JSON
curl -X POST 'http://localhost:8080/api/v1/album/My%20new%20album'      # 409 + JSON error
```

## Tasks -> code

| Task | Where |
|---|---|
| 1. Model, reactive repository, ETL | `model/Album`, `repository/AlbumRepository`, `etl/AlbumSetup` (`fetchAlbums()`, `loadAll()`) |
| 2. Router Functions API | `web/AlbumRouter`, `web/AlbumHandler`, `service/AlbumService` |
| 3. Backpressure with request(20) | `etl/BatchingSubscriber`, `AlbumSetup.loadWithBackpressure()` |

Set `app.etl.mode: simple` in `application.yml` to run the Task 1 baseline instead of the batched version.

## Expected ETL log (Task 3)

```
INFO  etl.AlbumSetup - request(20)
INFO  etl.BatchingSubscriber - onNext(id=1)
...                          (20 x onNext)
INFO  etl.BatchingSubscriber - onNext(id=20)
INFO  etl.AlbumSetup - request(20)
INFO  etl.BatchingSubscriber - onNext(id=21)
...
```

## Design notes

- `AlbumRepository.insertIfAbsent` is used by the ETL instead of `save()`: for an entity with a non-null id,
  Spring Data runs an UPDATE (and fails, no row exists). `ON CONFLICT DO NOTHING` also makes re-runs harmless.
- After the import the identity sequence is moved past `MAX(id)`, so ids of newly created albums don't collide.
- Duplicate names: checked with `existsByTitle`, and a unique index on `title` catches concurrent races;
  both end up as `AlbumAlreadyExistsException` -> HTTP 409 (handled via `RouterFunctions.Builder.onError`).
