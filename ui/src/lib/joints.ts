/** A table's or a topic's name in the parts it may break between: after `.`, `_`, `/` and `-`. */
export const joints = (text: string): string[] => text.split(/(?<=[._/-])(?!$)/);
