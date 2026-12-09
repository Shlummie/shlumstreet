async (page) => {
  const result = {started: new Date().toISOString(), controls: {}, consoleErrors: []};
  page.on('pageerror', e => result.consoleErrors.push(e.message));
  const catalog=await page.evaluate(async()=>await (await fetch('/api/models')).json());
  const selected=catalog.models.find(m=>m.isDefault)||catalog.models[0];
  const effort=selected.supportedReasoningEfforts[0]?.reasoningEffort||'';
  await page.getByRole('combobox', {name:'Source research', exact:true}).selectOption(selected.model);
  await page.getByRole('combobox', {name:'Source research reasoning effort', exact:true}).selectOption(effort);
  await page.getByRole('button', {name:'Save settings', exact:true}).click();
  await page.getByText('Settings saved. Subsequent jobs use your new selections.').waitFor();
  const saved = await page.evaluate(async()=>await (await fetch('/api/settings')).json());
  result.controls.modelRoutingSaved = saved.models.source.model === selected.model && saved.models.source.effort === (effort||null);
  await page.getByRole('combobox', {name:'Source research', exact:true}).selectOption('');
  await page.getByRole('button', {name:'Save settings', exact:true}).click();
  await page.getByRole('button', {name:'Resume', exact:true}).click();
  await page.getByRole('button', {name:'Stop', exact:true}).waitFor({state:'visible'});
  result.controls.resume = true;
  const stopStart = Date.now();
  await page.getByRole('button', {name:'Stop', exact:true}).click();
  await page.getByRole('button', {name:'Resume', exact:true}).waitFor({state:'visible'});
  result.controls.stopMilliseconds = Date.now()-stopStart;
  for (const name of ['Experiments','Paper Portfolio','Data Health','Opportunities']) {
    await page.getByRole('button', {name, exact:true}).click();
    result.controls[name] = await page.locator('h1').textContent();
  }
  await page.screenshot({path:'output/playwright/desktop.png',fullPage:false});
  result.desktopOverflow = await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth);
  await page.setViewportSize({width:390,height:844});
  await page.screenshot({path:'output/playwright/mobile.png',fullPage:true});
  result.mobileOverflow = await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth);
  result.final = await page.evaluate(async()=>{const s=await(await fetch('/api/status')).json();return {status:s.session.status,jobs:s.active_jobs.length,setup:s.setup.ready};});
  result.finished = new Date().toISOString();
  return result;
}
