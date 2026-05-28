import FileVault from "./components/FileVault";

// In a real app, `did` comes from your auth/session context.
// Change this to your actual DID during development.
const DID = import.meta.env.VITE_USER_DID || "did:web:alice.przma.local";

export default function App() {
  return <FileVault did={DID} />;
}
