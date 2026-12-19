interface RuntimeImage {
  id: string;
  repo_tags: string[];
  repo_digests: string[];
  size: string;
}

export function imagesForNodeStatus(images: RuntimeImage[], maxImages: number): Array<{ names: string[]; sizeBytes: number }> {
  if (!Number.isSafeInteger(maxImages) || maxImages < -1) throw new Error("maximum node status images must be -1 or greater");
  const result = images.flatMap((image) => {
    const sizeBytes = Number(image.size);
    if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0) return [];
    const names = [...new Set([...image.repo_tags].sort().concat([...image.repo_digests].sort()).filter((name) => name !== ""))];
    if (names.length === 0 && image.id !== "") names.push(image.id);
    return names.length === 0 ? [] : [{ names, sizeBytes }];
  }).sort((left, right) => right.sizeBytes - left.sizeBytes ||
    left.names.join("\0").localeCompare(right.names.join("\0")));
  return maxImages < 0 ? result : result.slice(0, maxImages);
}
