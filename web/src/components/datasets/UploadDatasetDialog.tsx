import { Loader2, Upload } from "lucide-react";
import { type FormEvent, useState } from "react";
import { useNavigate } from "react-router";
import { toast } from "sonner";

import { useUploadDataset } from "@/api/queries";
import { errorMessage } from "@/components/app/States";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";

import { FileDrop } from "./FileDrop";

export function UploadDatasetDialog() {
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [file, setFile] = useState<File | null>(null);
  const upload = useUploadDataset();
  const navigate = useNavigate();

  const reset = () => {
    setName("");
    setDescription("");
    setFile(null);
    upload.reset();
  };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!file) return;
    upload.mutate(
      { name: name.trim(), description: description.trim(), file },
      {
        onSuccess: (v) => {
          toast.success(`Uploaded ${v.sample_count} samples`);
          setOpen(false);
          reset();
          navigate(`/datasets/${v.dataset_id}`);
        },
      },
    );
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(o) => {
        setOpen(o);
        if (!o) reset();
      }}
    >
      <DialogTrigger asChild>
        <Button>
          <Upload /> Upload dataset
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>Upload a dataset</DialogTitle>
            <DialogDescription>
              Every line is checked; nothing is saved unless the whole file is valid.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-2">
            <Label htmlFor="ds-name">Name</Label>
            <Input
              id="ds-name"
              required
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="arithmetic"
            />
          </div>
          <div className="grid gap-2">
            <Label htmlFor="ds-desc">Description (optional)</Label>
            <Textarea
              id="ds-desc"
              rows={2}
              value={description}
              onChange={(e) => setDescription(e.target.value)}
            />
          </div>
          <FileDrop file={file} onFile={setFile} />
          {upload.isError && (
            <Alert variant="destructive">
              <AlertDescription className="whitespace-pre-wrap">
                {errorMessage(upload.error)}
              </AlertDescription>
            </Alert>
          )}
          <DialogFooter>
            <Button type="submit" disabled={!file || !name.trim() || upload.isPending}>
              {upload.isPending && <Loader2 className="animate-spin" />}
              Upload
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
