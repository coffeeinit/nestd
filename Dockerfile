# Nestd 1.2.1 - Ubuntu 24.04 + Erlang/OTP from apt.
FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      make erlang curl ca-certificates sqlite3 nodejs python3 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY src ./src
COPY assets ./assets
COPY bin ./bin
COPY scripts ./scripts
COPY Makefile nestd.yml.example ./
RUN make compile && make escript && mkdir -p data \
    && useradd --system --home /app --shell /usr/sbin/nologin nestd \
    && chown -R nestd:nestd /app
USER nestd
EXPOSE 8787 8788
HEALTHCHECK --interval=5s --timeout=2s --retries=12 --start-period=10s \
  CMD curl -fsS http://127.0.0.1:8787/health || exit 1
CMD ["sh", "-c", "exec erl -noshell -pa ebin -eval 'application:ensure_all_started(nestd), io:format(\"nestd up~n\"), receive after infinity -> ok end.'"]
