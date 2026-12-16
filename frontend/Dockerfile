# Same Node/npm major as development: the lockfile is written by npm 11, whose
# platform-package entries npm 10 (Node 20) refuses.
FROM node:26-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
# Inlined into the bundle at build time (see src/config.js)
ARG VITE_WS_URL=ws://localhost:8765
ARG VITE_API_URL=http://localhost:8080
ARG VITE_WS_TOKEN=
ENV VITE_WS_URL=$VITE_WS_URL VITE_API_URL=$VITE_API_URL VITE_WS_TOKEN=$VITE_WS_TOKEN
RUN npm run build

FROM nginx:1.27-alpine
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
HEALTHCHECK --interval=10s --timeout=3s CMD wget -qO- http://127.0.0.1/ >/dev/null || exit 1
