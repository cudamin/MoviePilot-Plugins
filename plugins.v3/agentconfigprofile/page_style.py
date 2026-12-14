"""MP Switch 的局部样式。只使用固定 CSS，宽度由宿主弹窗决定。"""

PAGE_STYLE = """
.mp-switch {
  --ink: rgb(var(--v-theme-on-surface)); --paper: rgb(var(--v-theme-surface));
  --muted: rgba(var(--v-theme-on-surface),.68); --line: rgba(var(--v-theme-on-surface),.13);
  --wash: rgba(var(--v-theme-on-surface),.04); --accent: rgb(var(--v-theme-primary));
  --direct: 108,66,205; --route: 0,119,119; --stack: 47,94,194;
  color: var(--ink); width: 100%; container: mp-switch / inline-size; font-size: 14px; line-height: 1.55;
}
.v-theme--dark .mp-switch { --direct: 201,177,255; --route: 105,225,207; --stack: 144,185,255; }
.mp-switch .ms-mode-direct { --mode: var(--direct); --glow: 121,77,228; }
.mp-switch .ms-mode-route { --mode: var(--route); --glow: 0,137,143; }
.mp-switch .ms-mode-stack { --mode: var(--stack); --glow: 45,98,216; }
.mp-switch *, .mp-switch *::before, .mp-switch *::after { box-sizing: border-box; }
.mp-switch :is(h2,h3,p) { margin: 0; color: inherit; line-height: 1.4; font-weight: 650; }
.mp-switch h2 { font-size: 17px; }
.mp-switch h3 { font-size: 15px; }
.mp-switch :is(.ms-wrap, .ms-main, .ms-tools, .ms-provider, .ms-queue-panel, .ms-actions) { min-width: 0; overflow-wrap: anywhere; }
.mp-switch .ms-muted { color: var(--muted); font-size: 13px; }
.mp-switch :is(.ms-actions,.ms-section-heading,.ms-provider-title,.ms-provider-bottom,.ms-current-label,.ms-current-mode,
    .ms-status,.ms-pagination,.ms-footer,.ms-rule,.ms-activation,.ms-catalog-row,.ms-confirm-body) {
  display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
}
.mp-switch :is(.ms-section-heading,.ms-pagination,.ms-rule,.ms-footer,.ms-catalog-row,.ms-confirm-body) { justify-content: space-between; }
.mp-switch .ms-icon { display: inline-flex; align-items: center; justify-content: center; flex: none; }
.mp-switch .ms-icon svg { width: 18px; height: 18px; }
.mp-switch .v-btn:not(.v-btn--icon) { min-width: 60px; max-width: 100%; min-height: 34px; height: auto;
  padding: 6px 13px; border-radius: 9px; font-size: 13px; font-weight: 550; text-transform: none; letter-spacing: 0; box-shadow: none; }
.mp-switch .v-btn__content { min-width: 0; white-space: normal; overflow-wrap: anywhere; line-height: 1.45; }
.mp-switch .v-btn--variant-outlined { border-color: rgba(var(--v-theme-on-surface),.2); }
.mp-switch :is(summary,a,.v-btn):focus-visible { outline: 2px solid var(--accent); outline-offset: 3px; }
.mp-switch .ms-current {
  position: relative; isolation: isolate; overflow: hidden; display: grid; grid-template-columns: minmax(0,1fr) auto;
  align-items: center; gap: 20px; padding: 23px 28px; border-radius: 17px; color: white;
  background: radial-gradient(ellipse at 78% 135%,rgba(var(--glow),.82),transparent 67%), linear-gradient(109deg,#191934,#313054);
}
.mp-switch .ms-current::before {
  content: ''; position: absolute; z-index: -1; inset: 0; pointer-events: none;
  background: repeating-radial-gradient(ellipse 38% 165% at 73% 190%,transparent 0 12px,rgba(255,255,255,.095) 13px,transparent 14px 19px);
  mask-image: linear-gradient(100deg,transparent 19%,black 52%,transparent 96%);
}
.mp-switch .ms-current-label { gap: 12px; color: #e1def7; font-size: 13px; }
.mp-switch .ms-current-mode { padding: 4px 10px; color: white; border: 1px solid #ffffff32; border-radius: 8px;
  background: #ffffff12; font-size: 12px; font-weight: 550; gap: 6px; }
.mp-switch .ms-current h2 { font-size: clamp(21px, 3cqi, 27px); letter-spacing: -.4px; margin: 9px 0 3px; }
.mp-switch .ms-current .ms-muted { color: #e1def7; }
.mp-switch .ms-current-side { display: grid; justify-items: end; gap: 14px; }
.mp-switch .ms-current .ms-status { color: #f0edff; font-size: 13px; }
.mp-switch .ms-current .ms-tone-success::before { background: #6af4c5; }
.mp-switch .ms-current .ms-tone-error::before { background: #ff928a; }
.mp-switch .ms-current .ms-tone-warning::before { background: #ffcd84; }
.mp-switch .ms-current .v-btn { color: white; border-color: #ffffff69; min-height: 38px; }
.mp-switch .ms-current .ms-save { color: #292548; background: white; }
.mp-switch .ms-current .ms-confirm { border: 0; padding: 0; max-width: 100%; }
.mp-switch .ms-current .ms-confirm > summary { background: white; color: #292548; border-radius: 9px;
  padding: 8px 13px; min-height: 38px; font-weight: 550; }
.mp-switch .ms-current .ms-confirm-body { max-width: 290px; background: #ffffff14; }
.mp-switch .ms-current .ms-confirm > summary:focus-visible { outline-color: white; }
.mp-switch .ms-current .v-btn:focus-visible { outline-color: white; }
.mp-switch .ms-activation { gap: 12px 18px; margin: 18px 0; }
.mp-switch .ms-activation > :nth-child(2) { flex: 1 1 210px; }
.mp-switch .ms-preview { font-weight: 600; color: rgb(var(--mode)); }
.mp-switch .ms-mode-tabs { display: flex; gap: 3px; padding: 4px; border-radius: 12px; background: var(--wash); border: 1px solid var(--line); }
.mp-switch .ms-mode-tab.v-btn { color: var(--muted); font-size: 14px; min-width: 92px; min-height: 37px; padding: 6px 10px; }
.mp-switch .ms-mode-tab .v-btn__content { gap: 6px; }
.mp-switch .ms-mode-tab.is-selected { color: rgb(var(--mode)); background: var(--paper); box-shadow: 0 1px 5px #1c173426; }
.mp-switch .ms-mode-dot { width: 6px; height: 6px; border-radius: 50%; background: rgb(var(--mode)); }
.mp-switch .ms-mode-activate.v-btn { background: rgb(var(--mode)); color: var(--paper); }
.mp-switch .ms-mode-activate.v-btn:disabled { opacity: 1; color: var(--muted); background: var(--wash); }
.mp-switch .ms-mode-activate.v-btn.is-running { background: none; color: rgb(var(--mode)); padding-inline: 0; }
.mp-switch .ms-mode-activate.is-running .v-btn__content::before { content: '✓'; margin-right: 6px; }
.mp-switch .ms-failover .v-btn__content::after { content: ''; width: 30px; height: 18px; border-radius: 12px; margin-left: 8px;
  background: radial-gradient(circle at 9px 50%,#fff 5px,transparent 6px),#8a8b98; }
.mp-switch .ms-failover[aria-checked=true] .v-btn__content::after {
  background: radial-gradient(circle at 21px 50%,#fff 5px,transparent 6px),#007777; }
.mp-switch .ms-notice { border-left: 3px solid var(--accent); padding: 8px 12px; margin: 10px 0; background: var(--wash);
  color: var(--muted); font-size: 13px; border-radius: 0 7px 7px 0; }
.mp-switch .ms-progress { padding: 14px 0; }
.mp-switch .ms-workspace { display: grid; grid-template-columns: minmax(0,1fr) minmax(280px,27%); gap: 28px;
  align-items: start; padding-top: 20px; margin-top: 18px; border-top: 1px solid var(--line); }
.mp-switch .ms-section-heading { min-height: 36px; margin-bottom: 12px; }
.mp-switch .ms-provider-list { display: grid; gap: 10px; grid-template-columns: minmax(0,1fr); }
.mp-switch .ms-provider { display: grid; grid-template-columns: minmax(0,1fr) auto; gap: 6px 16px; align-items: center;
  border-radius: 13px; padding: 15px 16px 8px; border: 1px solid var(--line); }
.mp-switch .ms-provider.is-active { border-color: rgba(var(--mode),.58); background: rgba(var(--mode),.045); }
.mp-switch :is(.ms-provider.is-active,.ms-catalog-row.is-selected) .v-btn--variant-tonal:disabled {
  color: rgb(var(--mode)) !important; opacity: 1; }
.mp-switch .ms-provider-head { display: grid; grid-template-columns: auto minmax(0,1fr); gap: 13px; align-items: center; }
.mp-switch .ms-avatar { display: grid; place-items: center; width: 40px; height: 40px;
  background: var(--wash); font-size: 17px; font-weight: 650; border-radius: 12px; }
.mp-switch .is-active .ms-avatar { background: rgba(var(--mode),.12); color: rgb(var(--mode)); }
.mp-switch .ms-provider-title { gap: 6px; margin-bottom: 3px; }
.mp-switch .ms-provider-title h3 { min-width: 0; }
.mp-switch .ms-provider-head .ms-muted { font-size: 12px; }
.mp-switch .ms-tag { background: var(--wash); color: var(--muted); font-size: 11px; border-radius: 5px; padding: 2px 6px; }
.mp-switch .ms-tag-primary { color: rgb(var(--mode)); background: rgba(var(--mode),.09); }
.mp-switch .ms-status { flex-wrap: nowrap; font-size: 12px; font-variant-numeric: tabular-nums; gap: 6px; }
.mp-switch .ms-status::before { content: ''; width: 7px; height: 7px; flex: none; border-radius: 50%; background: currentColor; }
.mp-switch .ms-provider-bottom { gap: 13px; }
.mp-switch .ms-tone-success { color: #107354; }
.mp-switch .ms-tone-error { color: #c3344d; }
.mp-switch .ms-tone-warning { color: #956013; }
.mp-switch .ms-tone-muted { color: var(--muted); }
.v-theme--dark .mp-switch .ms-tone-success { color: #66eac0; }
.v-theme--dark .mp-switch .ms-tone-error { color: #ff939b; }
.v-theme--dark .mp-switch .ms-tone-warning { color: #ffcd84; }
.mp-switch summary { display: flex; gap: 8px; align-items: center; cursor: pointer; color: var(--muted); list-style: none; font-size: 13px; }
.mp-switch summary::-webkit-details-marker { display: none; }
.mp-switch summary::after { content: ''; width: 7px; height: 7px; flex: none; border: solid currentColor; border-width: 0 1.5px 1.5px 0;
  transform: rotate(45deg); margin: -3px 4px 0 1px; }
.mp-switch details[open] > summary::after { transform: rotate(225deg); margin-top: 4px; }
.mp-switch summary:hover { color: var(--accent); }
.mp-switch .ms-more { grid-column: 1/-1; }
.mp-switch .ms-more > summary { margin-left: 53px; width: fit-content; min-height: 28px; font-size: 12px; }
.mp-switch .ms-more-body { border-top: 1px solid var(--line); padding-top: 12px; margin-top: 5px; }
.mp-switch .ms-more-body .ms-actions { margin-block: 6px; }
.mp-switch .ms-confirm { padding: 8px 0; border-top: 1px solid var(--line); }
.mp-switch .ms-confirm > summary { width: fit-content; min-height: 28px; }
.mp-switch .ms-confirm-body { padding: 10px 12px; margin: 8px 0; border-radius: 8px; background: var(--wash); }
.mp-switch .ms-tool { border-bottom: 1px solid var(--line); }
.mp-switch .ms-tool-heading { gap: 12px; min-height: 72px; padding: 12px 4px; }
.mp-switch .ms-tool-heading .ms-icon, .mp-switch .ms-empty .ms-icon { color: var(--accent); background: rgba(var(--v-theme-primary),.09);
  height: 38px; width: 38px; border-radius: 12px; }
.mp-switch .ms-tool-heading .ms-wrap { flex: 1; }
.mp-switch .ms-tool-heading strong { font-size: 14px; color: var(--ink); font-weight: 600; }
.mp-switch .ms-tool-heading .ms-muted { font-size: 12px; margin-top: 2px; }
.mp-switch .ms-tool[open] > summary strong { color: var(--accent); }
.mp-switch .ms-tool-body { padding: 0 4px 12px; }
.mp-switch .ms-tool-body > * + * { margin-top: 8px; }
.mp-switch .ms-tool-body .ms-actions { gap: 6px; }
.mp-switch .ms-tool-body .ms-button { min-width: 0; padding-inline: 9px; }
.mp-switch .ms-measure, .mp-switch .ms-tool-body > .ms-wrap { display: grid; gap: 8px; min-width: 0;
  font-size: 13px; overflow-wrap: anywhere; max-height: 430px; overflow-y: auto; }
.mp-switch .ms-measure .ms-button { justify-self: start; }
.mp-switch .ms-tool-body .ms-wrap > .ms-wrap { padding-block: 6px; border-top: 1px solid var(--line); }
.mp-switch .ms-tool-body .ms-wrap summary { color: var(--accent); padding-block: 6px; }
.mp-switch .ms-rule { font-size: 13px; padding-block: 4px; }
.mp-switch .ms-log { font-size: 13px; padding: 6px 0; border-top: 1px solid var(--line); }
.mp-switch .ms-log .ms-muted { font-size: 12px; }
.mp-switch .ms-queue-panel { border-radius: 14px; padding: 15px; margin-bottom: 18px; background: var(--wash); }
.mp-switch .ms-queue-panel .ms-section-heading { margin-bottom: 0; }
.mp-switch .ms-queue { list-style: none; margin: 10px 0; padding: 0; }
.mp-switch .ms-queue li { display: flex; gap: 12px; align-items: center; padding: 6px 0; }
.mp-switch .ms-queue-index { flex: none; display: grid; place-items: center; width: 24px; height: 24px; border-radius: 50%;
  color: var(--muted); background: var(--paper); font-size: 12px; }
.mp-switch .ms-catalog { margin-bottom: 20px; }
.mp-switch .ms-catalog .ms-section-heading { margin-bottom: 0; }
.mp-switch .ms-catalog-list { display: grid; grid-template-columns: repeat(auto-fit,minmax(min(100%,295px),1fr));
  gap: 8px; margin-top: 10px; max-height: 310px; overflow-y: auto; }
.mp-switch .ms-catalog-row { gap: 8px; padding: 12px; border: 1px solid var(--line); border-radius: 11px; }
.mp-switch .ms-catalog-row.is-selected { background: rgba(var(--mode),.05); border-color: rgba(var(--mode),.45); }
.mp-switch .ms-catalog-row .ms-wrap { flex: 1 1 100px; }
.mp-switch .ms-catalog-name { font-weight: 600; }
.mp-switch .ms-empty { text-align: center; border-radius: 14px; border: 1px dashed rgba(var(--v-theme-on-surface),.23);
  padding: 38px 14px; background: var(--wash); }
.mp-switch .ms-empty-title { font-size: 16px; margin: 10px 0 4px; font-weight: 600; }
.mp-switch .ms-pagination, .mp-switch .ms-footer { color: var(--muted); font-size: 12px; margin-top: 18px; }
.mp-switch .ms-footer { justify-content: start; gap: 18px; padding: 16px 60px 12px 0; border-top: 1px solid var(--line); }
.mp-switch .ms-footer a { color: inherit; text-decoration: underline; text-underline-offset: 3px; }
@container mp-switch (max-width: 970px) {
  .mp-switch .ms-workspace { grid-template-columns: minmax(0,1fr); gap: 20px; }
  .mp-switch .ms-tools { display: grid; grid-template-columns: repeat(2,minmax(0,1fr)); column-gap: 20px; align-items: start; }
  .mp-switch .ms-tools > :is(.ms-queue-panel,.ms-section-heading,.ms-tool[open]) { grid-column: 1/-1; }
}
@container mp-switch (max-width: 760px) {
  .mp-switch .ms-activation { gap: 10px; }
  .mp-switch .ms-mode-tabs { width: 100%; }
  .mp-switch .ms-mode-tab.v-btn { min-width: 0; flex: 1; padding: 6px; }
  .mp-switch .ms-mode-tab .v-btn__content { gap: 4px; }
  .mp-switch .ms-activation > :nth-child(2) { flex-basis: 160px; }
  .mp-switch .ms-provider { grid-template-columns: minmax(0,1fr); gap: 12px; }
  .mp-switch .ms-provider-bottom { justify-content: space-between; gap: 8px; }
  .mp-switch .ms-more > summary { margin: 0; min-height: 34px; }
  .mp-switch .ms-more { border-top: 1px solid var(--line); padding-top: 4px; }
}
@container mp-switch (max-width: 600px) {
  .mp-switch .ms-current { grid-template-columns: minmax(0,1fr); gap: 14px; padding: 18px; }
  .mp-switch .ms-current-label { gap: 8px; font-size: 12px; }
  .mp-switch .ms-current-side { justify-items: start; gap: 12px; }
  .mp-switch .ms-current-side .ms-actions { width: 100%; }
  .mp-switch .ms-current-side .v-btn { flex: 1 0 auto; }
  .mp-switch .ms-workspace { padding-top: 14px; margin-top: 13px; }
  .mp-switch .ms-activation { margin: 12px 0; }
  .mp-switch .ms-activation .ms-actions { margin-left: auto; }
  .mp-switch .ms-tools { display: block; }
  .mp-switch .ms-section-heading { margin-bottom: 8px; }
  .mp-switch .v-btn:not(.v-btn--icon) { min-height: 38px; padding-inline: 10px; }
  .mp-switch .ms-mode-tab.v-btn { padding-inline: 3px; }
  .mp-switch .ms-confirm > summary { min-height: 36px; }
  .mp-switch .ms-empty { padding: 24px 12px; }
  .mp-switch .ms-footer { padding-bottom: 42px; }
}
"""
