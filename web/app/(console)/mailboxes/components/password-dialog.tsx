"use client"

import * as React from "react"
import { useMutation, useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"

import { FormField } from "@/components/auth-form"
import { Spinner } from "@/components/spinner"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Label } from "@/components/ui/label"
import { Switch } from "@/components/ui/switch"
import {
  upstreamsApi,
  type EndpointInput,
  type ProbeReport,
  type Upstream,
  type UpstreamView,
} from "@/lib/api/upstreams"
import { errorText } from "@/lib/errors"
import { useT } from "@/lib/i18n"
import { qk } from "@/lib/queries"

import { ConnectionReport } from "./connection-report"
import { ServerFields, type ServerDraft } from "./server-fields"

/**
 * Servers and sign-in of an IMAP mailbox: host, port and TLS of IMAP and SMTP, the
 * IMAP login, and the SMTP login when SMTP signs in with an account of its own.
 */
export function PasswordDialog({
  upstream,
  onOpenChange,
}: {
  upstream: Upstream | null
  onOpenChange: (open: boolean) => void
}) {
  return (
    <Dialog open={!!upstream} onOpenChange={onOpenChange}>
      <DialogContent
        className="max-h-[90vh] overflow-y-auto sm:max-w-xl"
        // Most visits are for a new password: start there, not in the IMAP host.
        onOpenAutoFocus={(e) => {
          e.preventDefault()
          document.getElementById("new-pass")?.focus()
        }}
      >
        {upstream && (
          <PasswordForm
            upstream={upstream}
            onClose={() => onOpenChange(false)}
          />
        )}
      </DialogContent>
    </Dialog>
  )
}

type EndpointView = UpstreamView["imap"]

const draftOf = (e: EndpointView): ServerDraft => ({
  host: e.host,
  port: e.port ? String(e.port) : "",
  tls: e.tls as ServerDraft["tls"],
})

function endpoint(
  server: ServerDraft,
  username: string,
  password: string
): EndpointInput {
  return {
    host: server.host.trim(),
    port: Number(server.port),
    tls: server.tls,
    username,
    password,
  }
}

/** Whether the server or the login differs from the saved one: the gateway then
 * wants the password again. */
function moved(view: EndpointView, server: ServerDraft, username: string) {
  return (
    // The gateway stores host names in lower case.
    server.host.trim().toLowerCase() !== view.host ||
    Number(server.port) !== view.port ||
    server.tls !== view.tls ||
    username !== view.username
  )
}

function PasswordForm({
  upstream,
  onClose,
}: {
  upstream: Upstream
  onClose: () => void
}) {
  const t = useT()
  const qc = useQueryClient()
  const imapView = upstream.view.imap
  // An empty SMTP username signs in with the IMAP one (and its password): compare
  // against the login SMTP really uses, or an untouched form reads as changed.
  const smtpView = {
    ...upstream.view.smtp,
    username: upstream.view.smtp.username || imapView.username,
  }
  const hasSmtp = !!smtpView.host
  const wasSame = smtpView.username === imapView.username
  const [imapServer, setImapServer] = React.useState(draftOf(imapView))
  const [smtpServer, setSmtpServer] = React.useState(draftOf(smtpView))
  const [username, setUsername] = React.useState(imapView.username)
  const [password, setPassword] = React.useState("")
  const [sameCreds, setSameCreds] = React.useState(wasSame)
  // Starts with the saved login, so turning the switch off leaves a form that can
  // be saved rather than an empty field and a disabled button.
  const [smtpUser, setSmtpUser] = React.useState(smtpView.username)
  const [smtpPass, setSmtpPass] = React.useState("")

  const user = username.trim() || upstream.email
  const imapMoved = moved(imapView, imapServer, user)
  // The gateway keeps a stored password when the new one is empty, but a changed
  // server or login needs its password again.
  const imapMissing = imapMoved && !password
  const imap =
    password || imapMoved ? endpoint(imapServer, user, password) : undefined

  let smtp: EndpointInput | undefined
  let smtpMissing = false
  if (hasSmtp && sameCreds) {
    // SMTP follows IMAP: it gets the IMAP login and password.
    const m = moved(smtpView, smtpServer, user)
    if (password || m) {
      smtp = endpoint(smtpServer, user, password)
      smtpMissing = m && !password
    }
  } else if (hasSmtp) {
    const su = smtpUser.trim()
    const m = moved(smtpView, smtpServer, su)
    smtpMissing = !su || (m && !smtpPass)
    if (smtpPass || m) smtp = endpoint(smtpServer, su, smtpPass)
  }
  const serversOk =
    !!imapServer.host.trim() &&
    !!imapServer.port &&
    (!hasSmtp || (!!smtpServer.host.trim() && !!smtpServer.port))
  const ready = serversOk && !imapMissing && !smtpMissing
  const canSave = !!(imap || smtp) && ready
  const changes = { imap, smtp }

  // A test result counts only for the exact settings it was run with.
  const fingerprint = JSON.stringify(changes)
  const [tested, setTested] = React.useState<{
    fingerprint: string
    report: ProbeReport
  } | null>(null)
  const report = tested?.fingerprint === fingerprint ? tested.report : null
  const [error, setError] = React.useState("")

  const test = useMutation({
    mutationFn: () => upstreamsApi.testExisting(upstream.id, changes),
    meta: { silent: true },
    onMutate: () => setError(""),
    onSuccess: (r) => setTested({ fingerprint, report: r }),
    onError: (e) => setError(errorText(e)),
  })
  const save = useMutation({
    mutationFn: () => upstreamsApi.update(upstream.id, changes),
    onSuccess: () => {
      toast.success(t.mailboxes.passwordSaved)
      qc.invalidateQueries({ queryKey: qk.upstreams })
      qc.invalidateQueries({ queryKey: ["overview"] })
      onClose()
    },
  })
  const imapPassError = imapMissing || (sameCreds && smtpMissing)
  return (
    <>
      <DialogHeader>
        <DialogTitle>
          {t.mailboxes.passwordTitle(upstream.name || upstream.email)}
        </DialogTitle>
        <DialogDescription>{t.mailboxes.passwordHint}</DialogDescription>
      </DialogHeader>
      <form
        className="grid gap-5"
        onSubmit={(e) => {
          e.preventDefault()
          if (canSave) save.mutate()
        }}
      >
        <div className="grid gap-3">
          <ServerFields
            id="imap"
            title={t.mailboxes.imapServer}
            value={imapServer}
            onChange={setImapServer}
          />
          <div className="grid items-start gap-3 sm:grid-cols-2">
            <FormField
              id="imap-user"
              label={t.mailboxes.username}
              autoComplete="off"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
            />
            <FormField
              id="new-pass"
              label={t.mailboxes.password}
              type="password"
              autoComplete="new-password"
              hint={imapPassError ? undefined : t.mailboxes.keepPasswordHint}
              error={imapPassError ? t.mailboxes.passwordNeeded : undefined}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          </div>
        </div>
        {hasSmtp && (
          <div className="grid gap-3">
            <ServerFields
              id="smtp"
              title={t.mailboxes.smtpServer}
              value={smtpServer}
              onChange={setSmtpServer}
            />
            <div className="flex items-center gap-2">
              <Switch
                id="pw-same-creds"
                checked={sameCreds}
                onCheckedChange={setSameCreds}
              />
              <Label htmlFor="pw-same-creds" className="text-sm font-normal">
                {t.mailboxes.smtpSameCredentials}
              </Label>
            </div>
            {!sameCreds && (
              <div className="grid items-start gap-3 sm:grid-cols-2">
                <FormField
                  id="smtp-user"
                  label={t.mailboxes.username}
                  autoComplete="off"
                  value={smtpUser}
                  onChange={(e) => setSmtpUser(e.target.value)}
                />
                <FormField
                  id="smtp-pass"
                  label={t.mailboxes.password}
                  type="password"
                  autoComplete="new-password"
                  hint={smtpMissing ? undefined : t.mailboxes.keepPasswordHint}
                  error={
                    smtpMissing && smtpUser.trim()
                      ? t.mailboxes.passwordNeeded
                      : undefined
                  }
                  value={smtpPass}
                  onChange={(e) => setSmtpPass(e.target.value)}
                />
              </div>
            )}
          </div>
        )}
        {report && <ConnectionReport report={report} />}
        {error && <p className="text-sm text-destructive">{error}</p>}
        <DialogFooter>
          <Button type="button" variant="ghost" onClick={onClose}>
            {t.common.cancel}
          </Button>
          <Button
            type="button"
            variant="outline"
            disabled={!ready || test.isPending}
            onClick={() => test.mutate()}
          >
            {test.isPending && <Spinner />}
            {t.mailboxes.test}
          </Button>
          <Button type="submit" disabled={!canSave || save.isPending}>
            {save.isPending && <Spinner />}
            {t.common.save}
          </Button>
        </DialogFooter>
      </form>
    </>
  )
}
