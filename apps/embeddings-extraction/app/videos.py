from aperturedb.Constraints import predicate
import math
import logging


from aperturedb import QueryGenerator

logger = logging.getLogger(__name__)


class FindVideoQueryGenerator(QueryGenerator.QueryGenerator):

    """
        Generates n Video Queries for video processing
    """

    def __init__(
            self,
            pool,
            embedder,
            done_property: str,
            sample_rate_fps: int = 1,
            embedder_batch_size: int = 250):

        self.pool = pool
        self.embedder = embedder
        self.done_property = done_property
        self.sample_rate_fps = sample_rate_fps
        self.embedder_batch_size = embedder_batch_size
        self.strict_response_validation = True

        query = [{'FindVideo': {'constraints': predicate(self.done_property, '!=', True), 'results': {
            'list': ['_uniqueid']}, 'uniqueids': True}}]

        status, response, _ = self.pool.execute_query(query)
        if status != 0:
            raise RuntimeError(f"FindVideo count query failed: {response}")

        try:
            selection = response[0]["FindVideo"]
            if "entities" not in selection and selection.get("returned") != 0:
                raise RuntimeError(f"Invalid selection response: {response}")
            self._selected_ids = tuple(e["_uniqueid"] for e in selection.get("entities", []))
            total_videos = len(self._selected_ids)
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError(
                f"Invalid FindVideo count response: {response}") from exc

        if total_videos == 0:
            logger.warning("No videos to be processed. Continuing.")

        logger.info(f"Total videos to process: {total_videos}")

        self.batch_size = 2
        self.total_batches = int(math.ceil(total_videos / self.batch_size))

        self.len = self.total_batches

    def __len__(self):
        return self.len

    def getitem(self, idx):

        if idx < 0 or self.len <= idx:
            return None

        query = [{'FindVideo': {'constraints': predicate('_uniqueid', 'in', self._selected_ids[idx * self.batch_size:(
            idx + 1) * self.batch_size]), 'results': {'list': ['_uniqueid', '_frame_count', '_fps']}, 'uniqueids': True}}]

        return query, []

    def _execute_fresh(self, query, blobs=None):
        """Open a fresh transport for each I/O phase around long model work."""
        from aperturedb.CommonLibrary import execute_query

        with self.pool.get_connection() as template:
            client = template.clone()
            try:
                return execute_query(client, query, blobs or [])
            finally:
                client.close()

    def frames_to_embeddings(self, frames: list) -> list:
        """
        Convert frames to embeddings using the embedder.

        Args:
            frames: List of bytes array per frame

        Returns:
            List of embedding bytes
        """
        if not frames:
            return []

        try:
            # Generate embeddings
            all_embeddings = []
            batch_size = self.embedder_batch_size
            for i in range(0, len(frames), batch_size):
                logger.info(f"Generating embeddings for batch {i/batch_size+1}")
                batch = frames[i:i+batch_size]
                # Passing all frames at once to the embedder
                # caused memory issues. Splitting into batches.
                # batch size of 1000 = 250 * 4 workers = 1000 images works here
                # because we have images of size 224x224.
                # TODO : put a dynamic batcher in embedder.embed_images()
                embeddings = self.embedder.embed_images(batch)
                all_embeddings.extend(embeddings)

            # Convert to bytes
            embedding_bytes = [embedding.tobytes() for embedding in all_embeddings]

            logger.info(f"Generated {len(embedding_bytes)} embeddings from {len(frames)} frames")
            return embedding_bytes

        except Exception as e:
            logger.exception(f"Error generating embeddings from frames: {e}")
            raise RuntimeError("Video frame embedding failed") from e

    def response_handler(self, query, blobs, response, r_blobs):

        try:
            entities = response[0]["FindVideo"]["entities"]
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError(f"Invalid video response: {response}") from exc

        for entity in entities:
            uniqueid = entity["_uniqueid"]
            frame_count = entity["_frame_count"]
            fps = entity["_fps"]
            frames_per_sample = math.ceil(fps/self.sample_rate_fps)
            frame_spec = list(range(0, frame_count, frames_per_sample))
            query = [{
                "FindVideo": {
                    "constraints": predicate('_uniqueid', '==', uniqueid),
                    "blobs": True,
                    "as_image_container": "jpg",
                    "operations": [
                        {"type": "frames", "numbers": frame_spec},
                        {"type": "resize", "width": 224, "height": 224},
                    ],
                }
            }]
            status, frame_response, frame_blobs = self._execute_fresh(query)
            if status != 0:
                raise RuntimeError(f"Frame extraction failed: {frame_response}")
            if len(frame_blobs) != len(frame_spec):
                raise RuntimeError(
                    f"Expected {len(frame_spec)} frames, got {len(frame_blobs)}")
            # FindVideo returns an empty blob for an unavailable position.
            if not all(frame_blobs):
                raise RuntimeError("Missing video frame in sampled images")
            embeddings = self.frames_to_embeddings(frame_blobs)
            if len(embeddings) != len(frame_spec):
                raise RuntimeError(
                    f"Expected {len(frame_spec)} frame embeddings, got {len(embeddings)}")

            query2 = [
                {'FindVideo': {'_ref': 1, 'constraints': predicate('_uniqueid', '==', uniqueid)}}]
            for i, b in enumerate(embeddings):
                ind = i * 2 + 2
                query2.append({'AddClip': {'class': 'Clips', 'video_ref': 1, '_ref': ind, 'frame_number_range': {
                              'start': i * frames_per_sample, 'stop': min((i + 1) * frames_per_sample, frame_count)}}})
                query2.append({'AddDescriptor': {'_ref': ind + 1,
                                                 'class': self.embedder.descriptor_set,
                                                 'connect': {'ref': ind,
                                                             'class': 'ClipHasDescriptor'}}})
                query2.append({
                    "AddConnection": {
                        "class": "VideoHasDescriptor",
                        "src": 1,
                        "dst": ind + 1,
                        "properties": {
                            "start": i * frames_per_sample,
                            "stop": min((i + 1) * frames_per_sample, frame_count)
                        }
                    }
                })
            query2.append({
                "UpdateVideo": {
                    "ref": 1,
                    "properties": {
                        self.done_property: True,
                    },
                }
            })

            status, write_response, _ = self._execute_fresh(query2, embeddings)
            if status != 0:
                raise RuntimeError(f"Video embedding write failed: {write_response}")

            logger.info(f"Total frames processed: {len(frame_blobs)}")
