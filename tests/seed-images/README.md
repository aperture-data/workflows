# Detector test images

The shared `add-image` Compose service seeds the face and object detector tests
with the workflow base image and its current SDK. It inserts `TOTAL_IMAGES`
images and checks both the count and the SDK schema summary before detectors
start.

`sample.jpg` is the existing 500 KB detector fixture from
`aperturedata/wf-add-image`.
Keeping the fixture here removes the dependency on that obsolete executable image.
