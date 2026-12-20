# Builds every image from the one Dockerfile. CI overrides REGISTRY, TAGS
# and the platform; locally `docker buildx bake` loads them as prill-*:dev.

variable "REGISTRY" { default = "prill" }
variable "TAGS" { default = "dev" }
variable "VERSION" { default = "dev" }
variable "REVISION" { default = "unknown" }

group "default" {
  targets = ["catalog", "orchestrator", "results", "worker", "bff", "mock-llm"]
}

target "_common" {
  context    = "."
  dockerfile = "Dockerfile"
  args = {
    VERSION  = VERSION
    REVISION = REVISION
  }
}

target "catalog" {
  inherits = ["_common"]
  target   = "catalog"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-catalog:${t}"]
}
target "orchestrator" {
  inherits = ["_common"]
  target   = "orchestrator"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-orchestrator:${t}"]
}
target "results" {
  inherits = ["_common"]
  target   = "results"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-results:${t}"]
}
target "worker" {
  inherits = ["_common"]
  target   = "worker"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-worker:${t}"]
}
target "bff" {
  inherits = ["_common"]
  target   = "bff"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-bff:${t}"]
}
target "mock-llm" {
  inherits = ["_common"]
  target   = "mock-llm"
  tags     = [for t in split(",", TAGS) : "${REGISTRY}-mock-llm:${t}"]
}
