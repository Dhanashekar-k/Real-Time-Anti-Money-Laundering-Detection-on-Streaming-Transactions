# Review UI image (M14): the Vite build of web/ served by nginx, /api/ proxied to the review API.
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/ui/Dockerfile -t ui:<sha> --load .
#
# Run:  nginx (the image's own entrypoint); listens on 8080 as a non-root user.
# Env:  API_UPSTREAM  the review API's address, default http://api.aml.svc.cluster.local:8000 (the nginx
#       image's /etc/nginx/templates mechanism fills it into default.conf; `/api/x` goes to `<API>/x`,
#       as the Vite dev server's proxy does). NGINX_ENVSUBST_FILTER keeps nginx's own $variables.
# UNVERIFIED (no Docker in this step): that the two base tags exist as written and that the unprivileged
# nginx image reads /etc/nginx/templates. The first `make cloud-images-build` is the test.
FROM node:24-alpine AS build
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.29-alpine
ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=ui
ENV API_UPSTREAM=http://api.aml.svc.cluster.local:8000 \
    NGINX_ENVSUBST_FILTER=API_
COPY infra/docker/ui/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /web/dist /usr/share/nginx/html
EXPOSE 8080
