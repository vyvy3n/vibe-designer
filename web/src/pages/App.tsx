import React, { useEffect, useMemo, useRef, useState } from 'react'

type ThemeItem = {
  css_filename: string
  css_description: Record<string, any>
}

type StartWorkflowResponse = {
  session_id: string
  message: string
  sse_url: string
}

const api = {
  startWorkflow: async (githubUrl: string) => {
    const res = await fetch('/api/workflow/start', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ github_repo_url: githubUrl }),
    })
    if (!res.ok) throw new Error(await res.text())
    return (await res.json()) as StartWorkflowResponse
  },
  listThemes: async (themesDir: string) => {
    const url = new URL('/api/themes/list', window.location.origin)
    url.searchParams.set('themes_directory_path', themesDir)
    const res = await fetch(url.toString())
    if (!res.ok) throw new Error(await res.text())
    return (await res.json()) as { themes: ThemeItem[] }
  },
  applyTheme: async (themesDir: string, theme: string, mainCss: string) => {
    const res = await fetch('/api/themes/apply', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        themes_directory_path: themesDir,
        theme_filename: theme,
        main_css_file_path: mainCss,
      }),
    })
    if (!res.ok) throw new Error(await res.text())
    return await res.json()
  },
  generateMore: async (themesDir: string, originalCssPath: string) => {
    const res = await fetch('/api/themes/generate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        themes_directory_path: themesDir,
        original_css_file_path: originalCssPath,
      }),
    })
    if (!res.ok) throw new Error(await res.text())
    return await res.json()
  },
}

export default function App() {
  const [stage, setStage] = useState<'input' | 'stream' | 'themes'>('input')
  const [githubUrl, setGithubUrl] = useState('')
  const [sessionId, setSessionId] = useState('')
  const [sseUrl, setSseUrl] = useState('')
  const [terminalLines, setTerminalLines] = useState<string[]>([])
  const termRef = useRef<HTMLDivElement>(null)

  // Data from final SSE result
  const [themesDir, setThemesDir] = useState('')
  const [mainCssPath, setMainCssPath] = useState('')
  const [serverUrl, setServerUrl] = useState('')
  const [projectName, setProjectName] = useState('')
  const [originalCssBackupPath, setOriginalCssBackupPath] = useState('')

  const [themes, setThemes] = useState<ThemeItem[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string>('')

  useEffect(() => {
    if (termRef.current) {
      termRef.current.scrollTop = termRef.current.scrollHeight
    }
  }, [terminalLines])

  const start = async () => {
    setError('')
    if (!githubUrl.trim()) {
      setError('Please enter GitHub repository URL')
      return
    }
    setLoading(true)
    try {
      const res = await api.startWorkflow(githubUrl.trim())
      setSessionId(res.session_id)
      setSseUrl(res.sse_url)
      setStage('stream')
      // Start SSE
      const url = res.sse_url.startsWith('http') ? res.sse_url : `/workflow/events/${res.session_id}`
      const es = new EventSource(url)

      es.addEventListener('step', (ev: MessageEvent) => {
        try {
          const data = JSON.parse(ev.data)
          const line = `[${data.timestamp}] [${data.pattern}] ${data.message}`
          setTerminalLines((prev) => [...prev, line])
        } catch {
          setTerminalLines((prev) => [...prev, ev.data])
        }
      })
      es.addEventListener('error', (ev: MessageEvent) => {
        try {
          const data = JSON.parse(ev.data)
          setTerminalLines((prev) => [...prev, `ERROR: ${data.error}`])
        } catch {
          setTerminalLines((prev) => [...prev, 'ERROR'])
        }
      })
      es.addEventListener('result', async (ev: MessageEvent) => {
        try {
          const payload = JSON.parse(ev.data)
          const d = payload.data
          setTerminalLines((prev) => [...prev, `Workflow finished for ${d.project_name}`])

          setThemesDir(d.themes_directory_path)
          setMainCssPath(d.cloned_path ? `${d.cloned_path}/${d.main_css_path}` : d.main_css_path)
          setServerUrl(d.server_url)
          setProjectName(d.project_name)
          // Guess original backup path from themes dir
          setOriginalCssBackupPath(`${d.themes_directory_path}/original.css`)

          // Fetch themes
          try {
            const list = await api.listThemes(d.themes_directory_path)
            setThemes(list.themes)
          } catch (e) {
            console.error(e)
          }

          setStage('themes')
          es.close()
        } catch (e) {
          setTerminalLines((prev) => [...prev, 'Failed to parse result'])
        }
      })
    } catch (e: any) {
      setError(e?.message || 'Failed to start')
    } finally {
      setLoading(false)
    }
  }

  const applyTheme = async (name: string) => {
    if (!themesDir || !mainCssPath) return
    setLoading(true)
    try {
      await api.applyTheme(themesDir, name, mainCssPath)
    } catch (e: any) {
      setError(e?.message || 'Failed to apply theme')
    } finally {
      setLoading(false)
    }
  }

  const generateMore = async () => {
    if (!themesDir || !originalCssBackupPath) return
    setLoading(true)
    try {
      await api.generateMore(themesDir, originalCssBackupPath)
      const list = await api.listThemes(themesDir)
      setThemes(list.themes)
    } catch (e: any) {
      setError(e?.message || 'Failed to generate more themes')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex flex-col">
      <header className="border-b bg-white">
        <div className="max-w-7xl mx-auto px-4 py-3 flex items-center justify-between">
          <h1 className="text-lg font-semibold">UI Agent</h1>
          {serverUrl && (
            <a className="text-blue-600 hover:underline" href={serverUrl} target="_blank" rel="noreferrer">Open App</a>
          )}
        </div>
      </header>

      <main className="flex-1">
        {stage === 'input' && (
          <div className="max-w-2xl mx-auto py-16 px-4">
            <label className="block text-sm font-medium text-gray-700 mb-2">GitHub Repository URL</label>
            <input
              className="w-full border rounded px-3 py-2 focus:outline-none focus:ring-2 focus:ring-blue-500"
              placeholder="https://github.com/user/repo.git"
              value={githubUrl}
              onChange={(e) => setGithubUrl(e.target.value)}
            />
            {error && <p className="text-red-600 text-sm mt-2">{error}</p>}
            <button
              className="mt-4 bg-blue-600 text-white px-4 py-2 rounded hover:bg-blue-700 disabled:opacity-60"
              onClick={start}
              disabled={loading}
            >{loading ? 'Starting...' : 'Start'}</button>
          </div>
        )}

        {stage === 'stream' && (
          <div className="max-w-5xl mx-auto py-10 px-4">
            <div className="bg-black text-green-300 rounded-md p-4 h-[60vh] overflow-auto terminal-scroll font-mono text-sm">
              {terminalLines.map((line, idx) => (
                <div key={idx} className="whitespace-pre-wrap">{line}</div>
              ))}
            </div>
          </div>
        )}

        {stage === 'themes' && (
          <div className="h-[calc(100vh-56px)] flex">
            <div className="w-[420px] border-r bg-white p-4 overflow-auto">
              <div className="flex items-center justify-between mb-3">
                <div>
                  <div className="text-sm text-gray-500">Project</div>
                  <div className="font-medium">{projectName}</div>
                </div>
                <button
                  className="bg-indigo-600 text-white px-3 py-1.5 rounded hover:bg-indigo-700 disabled:opacity-60"
                  onClick={generateMore}
                  disabled={loading}
                >Generate More</button>
              </div>

              <div className="grid gap-3">
                {themes.map((t) => (
                  <div key={t.css_filename} className="border rounded p-3 hover:shadow">
                    <div className="flex items-center justify-between">
                      <div className="font-semibold">{t.css_filename}</div>
                      <button
                        className="text-sm bg-blue-600 text-white px-3 py-1 rounded hover:bg-blue-700"
                        onClick={() => applyTheme(t.css_filename)}
                      >Apply</button>
                    </div>
                    {t.css_description?.title && (
                      <div className="text-sm text-gray-700 mt-1">{t.css_description.title}</div>
                    )}
                    {Array.isArray(t.css_description?.representative_colors) && (
                      <div className="flex gap-1 mt-2">
                        {t.css_description.representative_colors.map((c: string, i: number) => (
                          <span key={i} className="inline-block w-5 h-5 rounded border" style={{ background: c }} title={c} />
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            </div>

            <div className="flex-1">
              {serverUrl ? (
                <iframe title="preview" src={serverUrl} className="w-full h-full border-0" />
              ) : (
                <div className="h-full flex items-center justify-center text-gray-500">Preview unavailable</div>
              )}
            </div>
          </div>
        )}
      </main>
    </div>
  )
}


