#!/bin/bash

# Source ROS2 and workspaces
source /opt/ros/$ROS_DISTRO/setup.bash
if test -d /ws/install; then
	source /ws/install/setup.bash
fi

# Execute the command passed into this entrypoint
exec "$@"