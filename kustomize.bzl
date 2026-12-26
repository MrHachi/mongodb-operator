"""
Pins and downloads the specified Kustomize binaries.
"""

load("@bazel_tools//tools/build_defs/repo:http.bzl", "http_archive")

# Get the SHA256 sums for the following block using this command:
# curl -fsSL https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize/${_KUSTOMIZE_VERSION}/checksums.txt \
#  | grep -E '_(darwin|linux)_(arm64|amd64)\.tar\.gz$'
# Example:
# curl -fsSL https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize/v5.8.1/checksums.txt \
#  | grep -E '_(darwin|linux)_(arm64|amd64)\.tar\.gz$'
_KUSTOMIZE_VERSION = "v5.8.1"
_KUSTOMIZE_PLATFORMS = {
    "darwin_amd64": struct(
        constraints = ["@platforms//os:macos", "@platforms//cpu:x86_64"],
        sha256 = "ee7cf0c1e3592aa7bb66ba82b359933a95e7f2e0b36e5f53ed0a4535b017f2f8",
    ),
    "darwin_arm64": struct(
        constraints = ["@platforms//os:macos", "@platforms//cpu:arm64"],
        sha256 = "8886f8a78474e608cc81234f729fda188a9767da23e28925802f00ece2bab288",
    ),
    "linux_amd64": struct(
        constraints = ["@platforms//os:linux", "@platforms//cpu:x86_64"],
        sha256 = "029a7f0f4e1932c52a0476cf02a0fd855c0bb85694b82c338fc648dcb53a819d",
    ),
    "linux_arm64": struct(
        constraints = ["@platforms//os:linux", "@platforms//cpu:arm64"],
        sha256 = "0953ea3e476f66d6ddfcd911d750f5167b9365aa9491b2326398e289fef2c142",
    ),
}

def kustomize_alias(name):
    """
    Provide platform-agnostic support for the "kustomize" tool in Bazel.

    Args:
        name: name of the tool alias to use (usually "kustomize")
    """
    choices = {}

    for platform, spec in _KUSTOMIZE_PLATFORMS.items():
        setting = name + "_" + platform
        native.config_setting(
            name = setting,
            constraint_values = spec.constraints,
        )
        choices[":" + setting] = "@kustomize_" + platform + "//:kustomize"

    native.alias(
        name = name,
        actual = select(choices),
    )

def _kustomize_impl(_):
    for platform, spec in _KUSTOMIZE_PLATFORMS.items():
        http_archive(
            name = "kustomize_" + platform,
            urls = [
                "https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize/{0}/kustomize_{0}_{1}.tar.gz".format(
                    _KUSTOMIZE_VERSION,
                    platform,
                ),
            ],
            sha256 = spec.sha256,
            build_file_content = 'exports_files(["kustomize"])',
        )

kustomize = module_extension(implementation = _kustomize_impl)
