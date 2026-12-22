interface RuntimeImage {
  id: string;
  repo_tags: string[];
  repo_digests: string[];
  size: string;
}

interface ImageStatus {
  names: string[];
  sizeBytes: number;
}

interface ImageCandidate {
  image: RuntimeImage;
  sizeBytes: number;
  index: number;
  status?: ImageStatus;
  key?: string;
}

function imageStatus(image: RuntimeImage, sizeBytes: number): ImageStatus | undefined {
  const names = [...new Set([...image.repo_tags].sort().concat([...image.repo_digests].sort()).filter((name) => name !== ""))];
  if (names.length === 0 && image.id !== "") names.push(image.id);
  return names.length === 0 ? undefined : { names, sizeBytes };
}

function candidateStatus(candidate: ImageCandidate): ImageStatus {
  return candidate.status ??= imageStatus(candidate.image, candidate.sizeBytes)!;
}

function candidateKey(candidate: ImageCandidate): string {
  return candidate.key ??= candidateStatus(candidate).names.join("\0");
}

function compareCandidates(left: ImageCandidate, right: ImageCandidate): number {
  return right.sizeBytes - left.sizeBytes || candidateKey(left).localeCompare(candidateKey(right)) || left.index - right.index;
}

function retainCandidate(heap: ImageCandidate[], candidate: ImageCandidate, limit: number): void {
  if (heap.length < limit) {
    let position = heap.length;
    heap.push(candidate);
    while (position > 0) {
      const parent = Math.floor((position - 1) / 2);
      if (compareCandidates(candidate, heap[parent]!) <= 0) break;
      heap[position] = heap[parent]!;
      position = parent;
    }
    heap[position] = candidate;
    return;
  }
  if (compareCandidates(candidate, heap[0]!) >= 0) return;
  let position = 0;
  while (position * 2 + 1 < heap.length) {
    let child = position * 2 + 1;
    if (child + 1 < heap.length && compareCandidates(heap[child + 1]!, heap[child]!) > 0) child++;
    if (compareCandidates(heap[child]!, candidate) <= 0) break;
    heap[position] = heap[child]!;
    position = child;
  }
  heap[position] = candidate;
}

export function imagesForNodeStatus(images: RuntimeImage[], maxImages: number): Array<{ names: string[]; sizeBytes: number }> {
  if (!Number.isSafeInteger(maxImages) || maxImages < -1) throw new Error("maximum node status images must be -1 or greater");
  if (maxImages === 0) return [];
  if (maxImages < 0 || maxImages >= images.length) {
    return images.flatMap((image) => {
      const sizeBytes = Number(image.size);
      if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0) return [];
      const status = imageStatus(image, sizeBytes);
      return status === undefined ? [] : [status];
    }).sort((left, right) => right.sizeBytes - left.sizeBytes ||
      left.names.join("\0").localeCompare(right.names.join("\0")));
  }
  const heap: ImageCandidate[] = [];
  for (let index = 0; index < images.length; index++) {
    const image = images[index]!;
    const sizeBytes = Number(image.size);
    if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0 ||
      (heap.length === maxImages && sizeBytes < heap[0]!.sizeBytes)) continue;
    if (image.id === "" && !image.repo_tags.some((name) => name !== "") &&
      !image.repo_digests.some((name) => name !== "")) continue;
    retainCandidate(heap, { image, sizeBytes, index }, maxImages);
  }
  return heap.sort(compareCandidates).map(candidateStatus);
}
