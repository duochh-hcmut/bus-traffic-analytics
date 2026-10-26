FROM apache/spark:4.0.2-scala2.13-java17-python3-r-ubuntu

USER root

# Needed for applyInPandasWithState (pandas) and Arrow-based execution (pyarrow).
RUN python3 -m pip install --no-cache-dir pandas pyarrow

# Restore the default non-root user used by the base image.
USER 185

