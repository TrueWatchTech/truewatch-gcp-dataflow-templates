# Flex template image for pubsub_to_truewatch. The same image is used to launch the job and as the
# worker SDK container (pass sdk_container_image=<this image> when running), so workers do not
# install anything at start-up.
#
# Base images, both pinned by digest:
#   launcher  gcr.io/dataflow-templates-base/python312-template-launcher-base, tag 20261104-rc00.
#             Every dated tag Google publishes for this base image carries an "rc" suffix; there is
#             no dated tag without one, so the suffix does not mean a pre-release was picked over a release.
#   SDK       apache/beam_python3.12_sdk:2.78.0 (ships pillow 13.0.0 and orjson 3.12.0; Python 3.12.16).

FROM gcr.io/dataflow-templates-base/python312-template-launcher-base:20261104-rc00@sha256:34bf679ffe6e0c588121d05ee19b825301345b642d6aef94589d1bdfdf11e51a AS template_launcher

FROM apache/beam_python3.12_sdk:2.78.0@sha256:bf536d721f825259329a396a20947b81ce8d0bbe08472b26f3f149c9957c1e56

ARG WORKDIR=/template
WORKDIR ${WORKDIR}

COPY requirements.txt requirements-lock.txt check_lock.py setup.py main.py ./
COPY truewatch_pubsub ./truewatch_pubsub

# check_lock.py fails the build (before any push) when the image's packages differ from
# requirements-lock.txt, so the lock always describes this image.
RUN pip install --no-cache-dir -r requirements.txt \
 && pip install --no-cache-dir --no-deps . \
 && pip check \
 && python check_lock.py requirements-lock.txt

COPY --from=template_launcher /opt/google/dataflow/python_template_launcher /opt/google/dataflow/python_template_launcher

ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${WORKDIR}/main.py"
# Dependencies are already in the image; stop the launcher from installing them again.
ENV PIP_NO_DEPS=True

# Workers start through the Beam SDK boot binary; the launcher path above is used by Dataflow
# when the image runs as the Flex template launcher.
ENTRYPOINT ["/opt/apache/beam/boot"]
