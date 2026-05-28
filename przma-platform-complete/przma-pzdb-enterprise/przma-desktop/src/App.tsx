import FileVault from "./components/FileVault";

export default function App() {
  return (
    <FileVault
      did="did:web:user1.przma.local"
      serverUrl="http://localhost:4000"
    />
  );
}
