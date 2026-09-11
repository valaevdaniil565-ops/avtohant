FROM node:24.15.0-alpine3.22 AS build-stage
WORKDIR /usr/app
ENV VITE_API_BASE_URL=/
COPY package.json ./
COPY package-lock.json ./
RUN npm install
COPY . ./
RUN npm run build

FROM nginx:1.29.8-alpine3.23
COPY --from=build-stage /usr/app/dist/ /usr/share/nginx/html
COPY nginx/conf.d/default.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
