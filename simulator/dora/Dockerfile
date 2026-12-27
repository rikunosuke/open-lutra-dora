# Robot Simulator - dora dataflow
# Build context: simulator/ (shares the sample data with the ROS 2 simulator)

FROM python:3.12-slim-bookworm

# dora must have the version that dora-recorder is built with.
RUN pip install --no-cache-dir dora-rs-cli==1.2.0 dora-rs==1.2.0 numpy

COPY frames/ /simulator/frames/
COPY joint_replay.json /simulator/
COPY dora/ /simulator/dora/

# dora writes its logs next to the dataflow.
WORKDIR /simulator/dora

# The robot is started again whenever it ends. The container has to go on,
# because the recorder shares its network and shared memory.
CMD ["sh", "-c", "while true; do dora up && dora start dataflow.yml --name robot --attach; sleep 2; done"]
