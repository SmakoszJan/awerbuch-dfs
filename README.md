Repozytorium zawiera raport oraz implementację algorytmu rozproszonego DFS z artykułu.

Algorytm należy uruchamiać komendą

```
go run main.go [--bench]
```

Zwykłe uruchomienie loguje zdarzenia oraz wprowadza losowe opóźnienie odbioru wiadomości dla każdego węzła sieci. Modyfikowalne parametry uruchomienia są opisane w funkcji `main`.

Przełącznik `--bench` uruchamia ciche, pozbawione opóźnień wywołanie dla kolejnych co raz większych losowych grafów.
