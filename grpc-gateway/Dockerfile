FROM debian:12

RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y wget unzip htop \
    git \
    gnupg2 software-properties-common

RUN wget -O- https://apt.corretto.aws/corretto.key | apt-key add -
RUN add-apt-repository -y 'deb https://apt.corretto.aws stable main'
# For some reason, needs to be run again for the repo to be usable
RUN add-apt-repository -y 'deb https://apt.corretto.aws stable main'
RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y java-25-amazon-corretto-jdk

# Install protoc
ENV PROTOC_VERSION=24.3
RUN wget https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-x86_64.zip \
    -O /protoc-${PROTOC_VERSION}-linux-x86_64.zip && \
    unzip /protoc-${PROTOC_VERSION}-linux-x86_64.zip -d /usr/local/ && \
    rm -f /protoc-${PROTOC_VERSION}-linux-x86_64.zip

RUN mkdir -p /code/output/
RUN mkdir -p /code/bin
ENV BASEPATH /code
ENV OUTPATH /code/output
ENV BINPATH /code/bin

COPY / ${BASEPATH}/
WORKDIR  $BASEPATH

ENV JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF8
RUN ./gradlew clean installDist

# Debian's golang-go is Go 1.19. Go 1.24+ uses hybrid post-quantum key exchange (X25519MLKEM768)
# by default, for both the gateway's HTTPS listener and its TLS connection to the server.
# Use the image's own architecture: an emulated Go toolchain crashes, e.g. amd64 Go on Apple Silicon.
ENV GO_VERSION=1.26.12
RUN ARCH=$(dpkg --print-architecture) && \
    case "$ARCH" in \
      amd64) GO_SHA256=625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f ;; \
      arm64) GO_SHA256=f9d17b1a3568a74cf5ff519f43de64dd6b90460fb0fc875324b3df8aba991428 ;; \
      *) echo "No Go checksum for $ARCH" >&2; exit 1 ;; \
    esac && \
    wget https://go.dev/dl/go${GO_VERSION}.linux-${ARCH}.tar.gz -O /go.tar.gz && \
    echo "${GO_SHA256}  /go.tar.gz" | sha256sum -c - && \
    tar -C /usr/local -xzf /go.tar.gz && \
    rm -f /go.tar.gz

RUN mkdir /go
ENV GOPATH /go
ENV PATH $GOPATH/bin:/usr/local/go/bin:$PATH

RUN mkdir -p "$GOPATH/src" "$GOPATH/bin" && chmod -R 777 "$GOPATH"

#use go modules to pin module versions
ENV GO111MODULE=on
ENV GRPC_GATEWAY_VERSION=2.10.0
ENV PROTOC_GEN_GO_VERSION=1.5.2
ENV GRPC_VERSION=1.46.0

RUN go mod init github.com/Yelp/nrtsearch

#install required go protoc plugins to build grpc-gateway server
RUN go get \
    github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@v${GRPC_GATEWAY_VERSION} \
    github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2@v${GRPC_GATEWAY_VERSION} \
    github.com/golang/protobuf/protoc-gen-go@v${PROTOC_GEN_GO_VERSION} \
    google.golang.org/grpc@v${GRPC_VERSION}

RUN go install \
    github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway \
    github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2
RUN go install github.com/golang/protobuf/protoc-gen-go@v${PROTOC_GEN_GO_VERSION}

ENV PROTO_PATH=/code/clientlib/src/main/proto
ENV PROTO_BUILD_PATH=/code/clientlib/build

#run protoc plugin for protoc-gen-go
RUN protoc \
-I $PROTO_PATH \
-I  $PROTO_BUILD_PATH/extracted-protos/main \
-I $PROTO_BUILD_PATH/extracted-include-protos/main \
--plugin=protoc-gen-go=$GOPATH/bin/protoc-gen-go \
--go_out=plugins=grpc:$OUTPATH \
$PROTO_PATH/yelp/nrtsearch/analysis.proto \
$PROTO_PATH/yelp/nrtsearch/luceneserver.proto \
$PROTO_PATH/yelp/nrtsearch/search.proto

RUN protoc \
-I $PROTO_PATH \
-I $PROTO_BUILD_PATH/extracted-protos/main \
-I $PROTO_BUILD_PATH/extracted-include-protos/main \
--plugin=protoc-gen-grpc-gateway=$GOPATH/bin/protoc-gen-grpc-gateway \
--grpc-gateway_out=logtostderr=true:$OUTPATH \
$PROTO_PATH/yelp/nrtsearch/analysis.proto \
$PROTO_PATH/yelp/nrtsearch/luceneserver.proto \
$PROTO_PATH/yelp/nrtsearch/search.proto

RUN protoc \
-I $PROTO_PATH \
-I $PROTO_BUILD_PATH/extracted-protos/main \
-I $PROTO_BUILD_PATH/extracted-include-protos/main \
--plugin=protoc-gen-openapiv2=$GOPATH/bin/protoc-gen-openapiv2 \
--openapiv2_out=logtostderr=true:$OUTPATH \
$PROTO_PATH/yelp/nrtsearch/analysis.proto \
$PROTO_PATH/yelp/nrtsearch/luceneserver.proto \
$PROTO_PATH/yelp/nrtsearch/search.proto

RUN cp $OUTPATH/yelp/nrtsearch/* grpc-gateway/
RUN cp $OUTPATH/github.com/Yelp/nrtsearch/* grpc-gateway/

# build go executables for various platforms
RUN for GOOS in darwin linux windows; do \
    for GOARCH in 386 amd64 arm64; do \
        echo "Building $GOOS-$GOARCH"; \
        export GOOS=$GOOS; \
        export GOARCH=$GOARCH; \
        go build -o bin/http_wrapper-$GOOS-$GOARCH http_wrapper.go; \
    done; \
done

CMD /bin/sh
