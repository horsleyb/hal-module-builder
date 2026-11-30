FROM node:20-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts
COPY . .
ARG VITE_HAL_AGENT_WS_URL=
ENV VITE_HAL_AGENT_WS_URL=$VITE_HAL_AGENT_WS_URL
RUN npm run type-check && npm run test:bridge
RUN npm run build

FROM nginx:1.27-alpine
COPY --from=build /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
