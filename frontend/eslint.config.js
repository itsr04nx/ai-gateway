import tseslint from 'typescript-eslint';
// src/legacy.ts is verbatim legacy script (@ts-nocheck); lint new typed code,
// shrink legacy.ts by extracting typed modules instead of reformatting it.
export default tseslint.config({ ignores: ['src/legacy.ts'] }, { files: ['src/**/*.{ts,tsx}'], extends: [...tseslint.configs.recommended], rules: { '@typescript-eslint/no-explicit-any': 'off' } });
