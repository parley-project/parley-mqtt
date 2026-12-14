# Parley MQTT

An MQTT broker and client for the Parley framework: MQTT 3.1.1 (ISO/IEC 20922) first, then MQTT 5.0.

The design, with every decision and the open items, is in the Claude Doc "parley-mqtt: Design".

This module is at its start. It holds no broker code yet; the first work is a benchmark that compares ways to
lay out the broker's store on a FileSource (see `src/test/java/us/bringardner/parley/mqtt/store/bench`).
