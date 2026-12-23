"""Installs the truewatch_pubsub package into the template image (dependencies come from
requirements.txt and the Beam SDK base image, so install_requires is intentionally empty)."""
import setuptools

setuptools.setup(
    name="truewatch-pubsub-to-truewatch",
    version="0.1.0",
    packages=["truewatch_pubsub"],
    python_requires=">=3.11",
)
