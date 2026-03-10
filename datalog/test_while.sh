#!/bin/bash

for ((i=1;;i++)); do
    make test
    if [ $? -ne 0 ]; then
        echo -e "\a"
	break
    fi
    echo "Count: $i"
done
