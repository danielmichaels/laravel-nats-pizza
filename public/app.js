(() => {
	const root = document.documentElement
	const $ = (id) => document.getElementById(id)
	const save = (key, value) => { try { localStorage.setItem(key, value) } catch {} }

	const night = matchMedia('(prefers-color-scheme: dark)')
	const isDark = () => root.dataset.theme ? root.dataset.theme === 'dark' : night.matches
	const switchTheme = () => {
		root.dataset.theme = isDark() ? 'light' : 'dark'
		save('pizza-theme', root.dataset.theme)
	}

	const narrow = matchMedia('(max-width: 800px)')
	const docks = ['wire', 'map']
	const isOpen = (name) => root.hasAttribute('data-' + name)
	const showDocks = () => {
		if (narrow.matches && docks.every(isOpen)) root.removeAttribute('data-map')
		for (const name of docks) {
			document.querySelector(`.peek[data-dock=${name}]`).setAttribute('aria-expanded', isOpen(name))
		}
	}
	const toggleDock = (name) => {
		const opening = !isOpen(name)
		root.toggleAttribute('data-' + name, opening)
		if (opening && narrow.matches) docks.filter((d) => d !== name).forEach((d) => root.removeAttribute('data-' + d))
		showDocks()
		save('pizza-dock', docks.filter(isOpen).join(' '))
	}
	narrow.addEventListener('change', showDocks)
	showDocks()

	customElements.define('path-packet', class extends HTMLElement {
		connectedCallback() {
			if (matchMedia('(prefers-reduced-motion: reduce)').matches) return
			requestAnimationFrame((now) => {
				if (!this.isConnected) return
				const map = this.closest('.message-path')
				map.openedAt ??= now
				const elapsed = now - map.openedAt
				const node = this.parentElement
				const { width, height, top, left } = node.getBoundingClientRect()
				const vertical = matchMedia('(max-width: 650px)').matches
				const down = `M${width / 2} -23 V0`
				const travel = (route, start, duration) => {
					const delay = Math.max(0, start - elapsed)
					this.animate({
						offsetPath: [`path('${route}')`, `path('${route}')`],
						offsetDistance: ['0%', '100%'], opacity: [0, 1, 1, 1, 0],
					}, { delay, duration, easing: 'ease-in-out' })
				}
				if (node.closest('.advance')) {
					travel(`M0 0 L${width} ${height}`, 2000, 700)
				} else if (node.closest('.path-start')) {
					travel(vertical ? down : `M-29 ${height / 2} H0`, node.nextElementSibling ? 0 : 550, 550)
				} else if (node.closest('.path-children')) {
					const branch = node.parentElement.getBoundingClientRect()
					travel(`M-29 ${branch.top - top} V${height / 2} H0`, 2000, node.nextElementSibling ? 650 : 950)
				} else if (node.closest('.path-next')) {
					const handover = Math.max(2000, elapsed) + 700
					travel(down, handover + (node.nextElementSibling ? 0 : 550), 550)
				} else {
					const fork = node.closest('.path-fork').getBoundingClientRect()
					travel(vertical ? `M-27 ${fork.top - top} V24 H0` :
						`M${fork.left + fork.width * .84 - left} -37 V-21 H${width / 2} V0`, 1100, 900)
				}
			})
		}
	})

	const panel = $('wire-detail')
	const part = (selector) => panel.querySelector(selector)
	let opener = null
	const unselect = () => document.querySelectorAll('.row.sel').forEach((r) => r.classList.remove('sel'))
	const openRow = (row) => {
		unselect()
		row.classList.add('sel')
		opener = row
		part('.wd-kind').textContent = row.querySelector('.kind').textContent + ', ' + row.querySelector('.tm').textContent
		part('.wd-subject').textContent = row.querySelector('.sj').textContent
		part('.wd-note').textContent = row.dataset.note || ''
		const headers = row.dataset.headers || ''
		part('.wd-headers').textContent = headers
		part('.wd-headers-wrap').hidden = headers === ''
		let payload = row.dataset.payload || ''
		try { payload = JSON.stringify(JSON.parse(payload), null, 2) } catch {}
		part('.wd-payload').textContent = payload || '(empty)'
		panel.hidden = false
		panel.scrollTop = 0
		part('.wd-close').focus()
	}
	const closeRow = () => {
		panel.hidden = true
		unselect()
		const back = opener?.isConnected ? opener : document.querySelector('.peek[data-dock=wire]')
		back.focus()
	}

	document.addEventListener('click', (e) => {
		const source = e.target.closest('.hop button')
		if (source) {
			const dialog = $(source.getAttribute('aria-controls'))
			dialog.showModal()
			dialog.scrollTop = 0
			return
		}
		if (e.target.closest('.theme')) return switchTheme()
		if (e.target.closest('.wd-close')) return closeRow()
		const peek = e.target.closest('.peek')
		if (peek) return toggleDock(peek.dataset.dock)
		const row = e.target.closest('.row')
		if (row) openRow(row)
	})
	document.addEventListener('keydown', (e) => {
		if (e.key === 'Escape' && !panel.hidden) return closeRow()
		const row = e.target.closest?.('.row')
		if (row && (e.key === 'Enter' || e.key === ' ')) {
			e.preventDefault()
			openRow(row)
		}
	})

	let conn = null
	const leave = (id) => {
		if (!id) return
		const body = new URLSearchParams({ _method: 'DELETE', conn: id })
		const token = document.querySelector('#conn input[name=_token]')
		if (token) body.set('_token', token.value)
		navigator.sendBeacon('/stream', body)
	}
	new MutationObserver(() => {
		const id = $('conn')?.dataset.conn
		if (id && id !== conn) {
			leave(conn)
			conn = id
		}
		const latest = document.querySelector('#wire-rows .row.store .sj')?.textContent || ''
		if ($('wire-peek').textContent !== latest) $('wire-peek').textContent = latest
		const tick = $('wire-rate')?.dataset.tick
		if (tick && tick !== lastTick) beat(tick)
	}).observe($('wire'), { subtree: true, childList: true, attributes: true, attributeFilter: ['data-conn', 'data-tick'] })
	addEventListener('pagehide', () => leave(conn))

	// The stream sends a rate every second. When it stops, say so instead
	// of showing an old rate. Datastar reconnects on its own.
	let lastTick = null
	let beatAt = Date.now()
	let stalled = false
	const showStalled = (on) => {
		stalled = on
		const status = $('wire-status')
		status.classList.toggle('on', !on)
		status.classList.toggle('stalled', on)
		status.textContent = on ? 'Updates paused' : 'live'
		if (on) $('wire-rate').textContent = ''
	}
	const beat = (tick) => {
		lastTick = tick
		beatAt = Date.now()
		if (stalled) showStalled(false)
	}
	const check = () => {
		if (!stalled && Date.now() - beatAt > 5000) showStalled(true)
	}
	setInterval(() => {
		check()
		const online = $('online')
		if (!online || stalled) return
		const now = serverTime(online)
		for (const el of online.querySelectorAll('[data-connected]')) {
			const text = clock(Math.floor((now - el.dataset.connected) / 1000))
			if (el.textContent !== text) el.textContent = text
		}
	}, 1000)
	// Timers in background tabs can run late, and a restored page has no
	// stream yet. Give the stream a fresh five seconds in both cases.
	addEventListener('pageshow', (e) => { if (e.persisted) beatAt = Date.now() })
	document.addEventListener('visibilitychange', () => { if (!document.hidden) check() })

	const clock = (seconds) => {
		const s = Math.max(0, seconds)
		return s < 60 ? s + 's' : Math.floor(s / 60) + 'm' + String(s % 60).padStart(2, '0') + 's'
	}
	let stamp = null
	let skew = 0
	const serverTime = (live) => {
		if (live.dataset.now !== stamp) {
			stamp = live.dataset.now
			skew = Date.now() - Number(stamp)
		}
		return Date.now() - skew
	}
	setInterval(() => {
		const live = $('line-live') || $('run-live')
		if (!live) return
		const now = serverTime(live)
		for (const el of $('page').querySelectorAll('[data-until]')) {
			const { since, until } = el.dataset
			if (since) {
				el.style.width = Math.min(100, Math.max(0, (now - since) / (until - since) * 100)) + '%'
			} else {
				const text = clock(Math.ceil((until - now) / 1000))
				if (el.textContent !== text) el.textContent = text
			}
		}
	}, 250)
})()
