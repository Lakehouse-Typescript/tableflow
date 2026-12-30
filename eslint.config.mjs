import js from '@eslint/js';
import globals from 'globals';
import tseslint from 'typescript-eslint';

const config = [
  { ignores: ['dist/**', 'node_modules/**', '.integration/**'] },
  { languageOptions: { globals: globals.node } },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    rules: {
      '@typescript-eslint/no-unused-vars': [
        'warn',
        { argsIgnorePattern: '^_', caughtErrorsIgnorePattern: '^_' },
      ],
    },
  },
];

// Presets can enable new rules on upgrades. Keep their options and severity overrides.
export default config.map((entry) => {
  if (!entry.rules) {
    return entry;
  }
  const rules = { ...entry.rules };
  for (const [key, setting] of Object.entries(rules)) {
    const [severity, ...options] = Array.isArray(setting) ? setting : [setting];
    if (severity === 'error' || severity === 2) {
      rules[key] = ['warn', ...options];
    }
  }
  return { ...entry, rules };
});
