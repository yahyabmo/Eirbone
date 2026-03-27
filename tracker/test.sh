#!/bin/bash

for i in $(seq 1 100); do
  { sleep 10; } | telnet 127.0.0.1 1234 &
done

wait
