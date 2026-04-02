FROM ubuntu:22.04

# Install dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    libpoco-dev \
    libboost-all-dev \
    libzookeeper-mt-dev \
    git \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy source code
COPY src/ /app/src/
COPY libs/ /app/libs/
COPY CMakeLists.txt /app/
COPY config/ /app/config/

# Build the project
RUN mkdir -p build && cd build && \
    cmake .. && \
    make

# Expose port
EXPOSE 8080

# Run the server
CMD ["./build/bin/replicant", "config/replicant-server.properties"]
