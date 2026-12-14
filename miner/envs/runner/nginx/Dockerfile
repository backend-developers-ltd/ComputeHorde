FROM ghcr.io/reef-technologies/nginx-rt:v1.4.1@sha256:f2b867afb1f58f2837decc3c8f12829f9dbd31ae11e1b9d1ca42f46607df8989
EXPOSE 80
ENV MINER_CACHE_MAX_BYTES=21474836480
COPY ./data/config_helpers /etc/nginx/config_helpers
COPY ./data/templates /etc/nginx/templates
