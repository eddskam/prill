import { FileUp } from "lucide-react";
import { useRef, useState } from "react";

import { formatBytes } from "@/lib/format";
import { cn } from "@/lib/utils";

/** A drop zone (and click-to-browse) for one `.jsonl` file. */
export function FileDrop({ file, onFile }: { file: File | null; onFile: (f: File | null) => void }) {
  const input = useRef<HTMLInputElement>(null);
  const [over, setOver] = useState(false);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label="Choose a JSONL file"
      onClick={() => input.current?.click()}
      onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && input.current?.click()}
      onDragOver={(e) => {
        e.preventDefault();
        setOver(true);
      }}
      onDragLeave={() => setOver(false)}
      onDrop={(e) => {
        e.preventDefault();
        setOver(false);
        onFile(e.dataTransfer.files[0] ?? null);
      }}
      className={cn(
        "hover:bg-accent/50 flex cursor-pointer flex-col items-center gap-1 rounded-lg border-2 border-dashed px-4 py-8 text-center text-sm transition-colors",
        over && "border-primary bg-accent",
      )}
    >
      <FileUp className="text-muted-foreground mb-1 size-6" />
      {file ? (
        <>
          <span className="font-medium">{file.name}</span>
          <span className="text-muted-foreground">{formatBytes(file.size)} · click to change</span>
        </>
      ) : (
        <>
          <span className="font-medium">Drop a .jsonl file here, or click to browse</span>
          <span className="text-muted-foreground">
            One JSON object per line: <code>input</code>, optional <code>expected</code> and{" "}
            <code>metadata</code>
          </span>
        </>
      )}
      <input
        ref={input}
        type="file"
        accept=".jsonl,.ndjson,application/x-ndjson,application/jsonl"
        className="hidden"
        data-testid="file-input"
        onChange={(e) => onFile(e.target.files?.[0] ?? null)}
      />
    </div>
  );
}
