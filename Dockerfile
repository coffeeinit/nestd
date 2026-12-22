# Nestd 1.1.0 - Ubuntu 24.04 + Erlang/OTP from apt.
FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
# Build deps: make+erlang (Makefile compile/escript), curl (healthcheck),
# sqlite3/nodejs/python3 (cell SQL + JS/Python workers), ca-certificates (TLS).
# sh/sed/cp/mkdir/tee are in the ubuntu base image.
RUN apt-get update && apt-get install -y --no-install-recommends \
      make erlang curl ca-certificates sqlite3 nodejs python3 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY src ./src
COPY assets ./assets
COPY bin ./bin
COPY scripts ./scripts
COPY Makefile nestd.yml.example ./
RUN make compile && make escript && mkdir -p data
EXPOSE 8787 8788
HEALTHCHECK --interval=5s --timeout=2s --retries=12 \
  CMD curl -fsS http://127.0.0.1:8787/health || exit 1
CMD ["sh", "-c", "exec erl -noshell -pa ebin -eval 'application:ensure_all_started(nestd), io:format(\"nestd up~n\"), receive after infinity -> ok end.'"]
